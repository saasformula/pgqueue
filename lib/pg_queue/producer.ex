defmodule PgQueue.Producer do
  @moduledoc """
  Polls a single pgmq queue and dispatches claimed jobs to their workers.

  Concurrency is bounded by `:concurrency`: the producer never has more than that
  many jobs running at once. Each job runs — and acknowledges its own outcome —
  in a monitored task under `PgQueue.TaskSupervisor` (see
  `PgQueue.execute_claimed/2`), so a job crash never takes the producer down
  and a producer restart never loses a finished job's ack. The task's completion
  report is pure capacity bookkeeping; only a task that dies *before* its ack
  (killed mid-run) is applied by the producer, as a retryable `{:error, _}`,
  from the `:DOWN` fallback.

  A single periodic timer drives polling; finishing a job triggers an immediate
  top-up dispatch without stacking extra timers, and `PgQueue.Notifier` can
  nudge the producer out-of-band. Jobs that finish together share that top-up:
  the first to free its slot queues one `:claim` behind the results already
  waiting, the others queue nothing while it waits, and that one read claims
  for every slot they gave back. A nudge from the notifier (`:notify`) takes
  the same path: it queues that `:claim` unless one is already waiting, which
  will claim the new messages too.

  With `fifo: true`, claiming goes through `PgQueue.Pgmq.read_grouped_head/4`
  instead of plain reads: the strict per-group FIFO described there.

  While its queue is paused (`PgQueue.pause_queue/1`) a producer claims
  nothing; the jobs it is running finish.
  """

  use GenServer

  require Logger

  alias PgQueue.Config
  alias PgQueue.Pgmq

  @doc false
  def child_spec(opts) do
    queue = Keyword.fetch!(opts, :queue)

    %{
      id: {__MODULE__, queue},
      start: {__MODULE__, :start_link, [opts]}
    }
  end

  # Named after its queue in PgQueue.Registry, so PgQueue.Notifier can look it
  # up and nudge it on a fresh insert, and its crash reports name the queue.
  # `child_specs/0` starts the registry ahead of the producers. A queue runs
  # one producer per instance: a second start is refused, with
  # `{:error, {:already_started, pid}}`.
  def start_link(opts) do
    queue = Keyword.fetch!(opts, :queue)
    name = {:via, Registry, {PgQueue.Registry, {:producer, queue}}}
    GenServer.start_link(__MODULE__, opts, name: name)
  end

  @doc false
  # The queues that have a producer on this instance, configured or started
  # by `PgQueue.Discovery`; `[]` while `PgQueue.Registry` is not running.
  @spec running_queues() :: [PgQueue.Pgmq.queue()]
  def running_queues do
    Registry.select(PgQueue.Registry, [{{{:producer, :"$1"}, :_, :_}, [], [:"$1"]}])
  rescue
    ArgumentError -> []
  end

  @impl true
  def init(opts) do
    queue = Keyword.fetch!(opts, :queue)
    fifo = Keyword.get(opts, :fifo, false)
    # A queue PgQueue.Discovery started: its owner may drop it at any time, so
    # nothing here may create it.
    runtime = Keyword.get(opts, :runtime, false)

    if fifo, do: ensure_fifo_index(queue, create: not runtime)

    state = %{
      queue: queue,
      fifo: fifo,
      concurrency: Keyword.get(opts, :concurrency, 1),
      poll_interval: Keyword.get(opts, :poll_interval, Config.fetch!(:poll_interval)),
      job_timeout: Keyword.get(opts, :job_timeout, Config.fetch!(:job_timeout)),
      # task ref => the Job it is running
      running: %{},
      # Whether a :claim is waiting in the inbox (`queue_claim/1`).
      claim_queued: false
    }

    {:ok, state, {:continue, :poll}}
  end

  @impl true
  def handle_continue(:poll, state) do
    state = dispatch(state)
    schedule_poll(state.poll_interval)
    {:noreply, state}
  end

  @impl true
  def handle_info(:poll, state) do
    state = dispatch(state)
    schedule_poll(state.poll_interval)
    {:noreply, state}
  end

  # An out-of-band nudge from PgQueue.Notifier, for new messages in the queue.
  # It wakes the producer like a freed slot (`queue_claim/1`): a :claim
  # already waiting will read for the new messages too, so reading now as well
  # would make two reads where one would do. It schedules no timer: the
  # periodic :poll loop stays the only timer owner.
  def handle_info(:notify, state), do: {:noreply, queue_claim(state)}

  # Our own wake-up, after slots were freed or new messages were reported
  # (`queue_claim/1`): from here on, either queues the next one.
  def handle_info(:claim, state), do: {:noreply, dispatch(%{state | claim_queued: false})}

  # A job task finished, having already applied its own outcome: free the slot
  # and wake ourselves to top up — never apply again here.
  def handle_info({ref, _outcome}, state) when is_map_key(state.running, ref) do
    Process.demonitor(ref, [:flush])
    {_job, running} = Map.pop(state.running, ref)
    {:noreply, queue_claim(%{state | running: running})}
  end

  # A job task went down abnormally — killed mid-run, since `run_job/1` traps
  # ordinary failures and `execute_claimed/2` rescues ack failures. The task
  # never applied an outcome, so apply a retryable error for it rather than
  # leave the job to wait out its visibility timeout. In the sliver where the
  # kill landed between the task's ack and its reply, this re-apply is a
  # no-op: archive stamps are first-write-wins, and a vt reset on a message
  # the ack already archived touches nothing.
  def handle_info({:DOWN, ref, :process, _pid, reason}, state)
      when is_map_key(state.running, ref) do
    {job, running} = Map.pop(state.running, ref)
    safe_apply_result(state.queue, job, {:error, {:down, reason}})
    {:noreply, queue_claim(%{state | running: running})}
  end

  def handle_info(_msg, state), do: {:noreply, state}

  # Claims up to the free capacity and starts a task per claimed job.
  defp dispatch(state) do
    capacity = state.concurrency - map_size(state.running)

    if capacity > 0 do
      {running, discarded?} =
        state
        |> safe_claim(capacity)
        |> Enum.reduce({state.running, false}, fn message, {acc, discarded?} ->
          case PgQueue.safe_decode(state.queue, message) do
            {:ok, job} ->
              task =
                Task.Supervisor.async_nolink(PgQueue.TaskSupervisor, PgQueue, :execute_claimed, [
                  state.queue,
                  job
                ])

              {Map.put(acc, task.ref, job), discarded?}

            # A malformed message would raise again on every future claim:
            # crashing here would wipe `running` (orphaning every in-flight
            # job's result) and re-claim the same message after each restart,
            # forever. Archive it as discarded and keep the producer alive.
            {:error, error} ->
              PgQueue.discard_undecodable(state.queue, message, error)
              {acc, true}
          end
        end)

      # A discarded message starts no task, so unlike every other claimed
      # message it will never send the completion report that tops the queue
      # back up. Wake ourselves, so the jobs behind it are claimed now rather
      # than on the next poll tick.
      state = %{state | running: running}
      if discarded?, do: queue_claim(state), else: state
    else
      state
    end
  end

  # Wakes the producer to claim for the slots freed so far and the messages
  # the notifier reported, unless a wake-up is already waiting in its inbox. The :claim goes to the back, behind every
  # result already there, so one read claims for all the slots they free, and
  # results arriving while it waits only free their slots: it claims for those
  # too. A busy producer would otherwise queue a wake-up per finished job and
  # handle each in turn, reading for the one or two slots freed since the last
  # read while the results behind them waited, their slots idle.
  defp queue_claim(%{claim_queued: true} = state), do: state

  defp queue_claim(state) do
    send(self(), :claim)
    %{state | claim_queued: true}
  end

  # A failed read (the database restarting, a failover, a queue this role may
  # not read) is an empty one: the next poll tries again. A crash would not fix
  # it, only spend a restart budget: for a configured queue that is the host's
  # own supervisor's, which a database outage would use up within seconds.
  defp safe_claim(state, capacity) do
    claim(state, capacity)
  rescue
    error ->
      Logger.warning("PgQueue: could not read #{state.queue}: #{Exception.message(error)}")
      []
  end

  # A paused queue (`PgQueue.pause_queue/1`) claims nothing: the pause is read
  # in the claiming statement, so the producer keeps no state of its own about
  # it and resumes at its first claim after the pause is lifted.
  defp claim(%{fifo: true} = state, capacity) do
    vt = claim_vt(state.job_timeout)
    Pgmq.read_grouped_head(state.queue, vt, capacity, unless_paused: true)
  end

  defp claim(state, capacity),
    do: Pgmq.read(state.queue, claim_vt(state.job_timeout), capacity, unless_paused: true)

  # set max timeout for 3 days
  defp claim_vt(:infinity), do: 3 * 86_400
  defp claim_vt(ms), do: max(1, div(ms, 1_000))

  # Losing this DDL race to a concurrently-booting node is harmless — the index
  # is IF NOT EXISTS — and fifo reads work (slower) without it.
  defp ensure_fifo_index(queue, opts) do
    Pgmq.create_fifo_index(queue, opts)
  rescue
    error ->
      Logger.warning("PgQueue: could not create fifo index on #{queue}: #{inspect(error)}")
  end

  defp safe_apply_result(queue, job, result) do
    PgQueue.apply_result(queue, job, result)
  rescue
    error ->
      Logger.error("PgQueue: apply_result failed for msg_id=#{job.id}: #{inspect(error)}")
  end

  defp schedule_poll(interval), do: Process.send_after(self(), :poll, interval)
end

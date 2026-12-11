defmodule PgQueue.Producer do
  @moduledoc """
  Polls a single pgmq queue and dispatches claimed jobs to their workers.

  Concurrency is bounded by `:concurrency`: the producer never has more than that
  many jobs running at once. Each job runs — and acknowledges its own outcome —
  in a monitored task under `PgQueue.TaskSupervisor` (see
  `PgQueue.execute_claimed/3`), so a job crash never takes the producer down
  and a producer restart never loses a finished job's ack. The task's completion
  report is pure capacity bookkeeping; only a task that dies *before* its ack
  (killed mid-run) is applied by the producer, as a retryable `{:error, _}`,
  from the `:DOWN` fallback.

  A job's claim hides it for `:job_timeout`. With a `:heartbeat`, its task
  renews the claim every that many milliseconds while the job runs (see
  `PgQueue.execute_claimed/3`), so the claim lasts as long as the job, and
  lapses within `:job_timeout` once its runner is gone.

  When the producer is shut down (by its supervisor, or `GenServer.stop/1`),
  it kills the jobs it is running and makes their messages visible again at
  once, taking back the attempt each claim counted, then notifies the queue,
  so another instance runs them right away instead of after their claim runs
  out. A job that finished first keeps its outcome. A producer that crashes
  leaves its jobs running: they acknowledge themselves.

  A single periodic timer drives polling; finishing a job triggers an immediate
  top-up dispatch without stacking extra timers, and `PgQueue.Notifier` can
  nudge the producer out-of-band. Jobs that finish together share that top-up:
  each frees its slot and queues a wake-up behind the results already waiting,
  so one read claims for every slot they gave back.

  With `fifo: true`, claiming goes through `PgQueue.Pgmq.read_grouped_head/3`
  instead of plain reads: the strict per-group FIFO described there.
  """

  use GenServer

  require Logger

  alias PgQueue.Config
  alias PgQueue.Pgmq
  alias PgQueue.Queues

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
      heartbeat: Keyword.get(opts, :heartbeat, Config.fetch!(:heartbeat)),
      # task ref => {task pid, the Job it is running}
      running: %{}
    }

    # So a shutdown runs terminate/2, which releases the running jobs.
    Process.flag(:trap_exit, true)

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

  # An out-of-band nudge (PgQueue.Notifier, a finished job, or dispatch itself
  # after discarding an undecodable message): dispatch now, but do not schedule
  # another timer — the periodic :poll loop stays the only timer owner.
  def handle_info(:notify, state), do: {:noreply, dispatch(state)}

  # A job task finished, having already applied its own outcome: free the slot
  # and wake ourselves to top up — never apply again here. The wake-up goes to
  # the back of the inbox, behind every result already waiting there, so one
  # read claims for all the slots they free instead of one read per result: a
  # busy producer would otherwise spend a database round trip on every
  # finished job, one at a time, while the others' slots sat idle. A wake-up
  # that finds no free slot left reads nothing.
  def handle_info({ref, _outcome}, state) when is_map_key(state.running, ref) do
    Process.demonitor(ref, [:flush])
    {_task, running} = Map.pop(state.running, ref)
    send(self(), :notify)
    {:noreply, %{state | running: running}}
  end

  # A job task went down abnormally — killed mid-run, since `run_job/1` traps
  # ordinary failures and `execute_claimed/3` rescues ack failures. The task
  # never applied an outcome, so apply a retryable error for it rather than
  # leave the job to wait out its visibility timeout. In the sliver where the
  # kill landed between the task's ack and its reply, this re-apply is a
  # no-op: archive stamps are first-write-wins, and a vt reset on a message
  # the ack already archived touches nothing.
  def handle_info({:DOWN, ref, :process, _pid, reason}, state)
      when is_map_key(state.running, ref) do
    {{_pid, job}, running} = Map.pop(state.running, ref)
    safe_apply_result(state.queue, job, {:error, {:down, reason}})
    send(self(), :notify)
    {:noreply, %{state | running: running}}
  end

  def handle_info(_msg, state), do: {:noreply, state}

  # Shut down (a supervisor's :shutdown, or GenServer.stop/1): release the
  # running jobs to the other instances. After a crash the jobs keep running
  # and acknowledge themselves, as they always have.
  @impl true
  def terminate(reason, state) do
    if shutdown?(reason), do: release_running(state)
    :ok
  end

  defp shutdown?(:normal), do: true
  defp shutdown?(:shutdown), do: true
  defp shutdown?({:shutdown, _}), do: true
  defp shutdown?(_crash), do: false

  # Kills every running job first, so none of them can still acknowledge
  # once another instance has its message, then releases the messages of
  # those that hadn't finished, in one statement, and notifies the queue. A
  # failure leaves the messages to come back when their claim runs out.
  defp release_running(%{running: running}) when running == %{}, do: :ok

  defp release_running(state) do
    Enum.each(state.running, fn {_ref, {pid, _job}} -> Process.exit(pid, :kill) end)

    claims =
      for {ref, {_pid, job}} <- state.running,
          not finished?(ref),
          do: {job.id, job.enqueued_at, job.attempt}

    case Pgmq.release(state.queue, claims) do
      0 ->
        :ok

      released ->
        Pgmq.notify(state.queue)
        Logger.info("PgQueue: #{state.queue} shut down and released #{released} running job(s)")
    end
  rescue
    error -> release_failed(state.queue, Exception.message(error))
  catch
    :exit, reason -> release_failed(state.queue, inspect(reason))
  end

  defp release_failed(queue, why) do
    Logger.warning(
      "PgQueue: could not release the running jobs of #{queue}, which come back " <>
        "when their claim runs out: #{why}"
    )
  end

  # Waits for a killed task to go down, and tells whether it had applied its
  # outcome before: its reply then reached us ahead of its :DOWN.
  defp finished?(ref) do
    receive do
      {:DOWN, ^ref, :process, _pid, _reason} ->
        receive do
          {^ref, _outcome} -> true
        after
          0 -> false
        end
    after
      # A killed process always goes down: this only guards the shutdown.
      # Left out, the job's message comes back when its claim runs out.
      2_000 -> true
    end
  end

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
                  job,
                  heartbeat_opts(state)
                ])

              {Map.put(acc, task.ref, {task.pid, job}), discarded?}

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
      # back up. Nudge ourselves — the same wake-up the notifier sends — so
      # the jobs behind it are claimed now rather than on the next poll tick.
      if discarded?, do: send(self(), :notify)

      %{state | running: running}
    else
      state
    end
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

  defp claim(%{fifo: true} = state, capacity),
    do: Pgmq.read_grouped_head(state.queue, Queues.claim_seconds(state.job_timeout), capacity)

  defp claim(state, capacity),
    do: Pgmq.read(state.queue, Queues.claim_seconds(state.job_timeout), capacity)

  # Each renewal hides the job for as long as its first claim did.
  defp heartbeat_opts(%{heartbeat: nil}), do: []

  defp heartbeat_opts(state),
    do: [heartbeat: state.heartbeat, claim: Queues.claim_seconds(state.job_timeout)]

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

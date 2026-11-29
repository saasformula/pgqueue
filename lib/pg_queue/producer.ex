defmodule PgQueue.Producer do
  @moduledoc """
  Polls a single pgmq queue and dispatches claimed jobs to their workers.

  Concurrency is bounded by `:concurrency`: the producer never has more than that
  many jobs running at once. Each job runs — and acknowledges its own outcome —
  in a monitored task under `PgQueue.TaskSupervisor`
  (`PgQueue.execute_claimed/2`), so a job crash can never take the producer
  down, and a job that finishes while its producer is restarting is still
  archived instead of staying claimed until the visibility timeout re-runs it.
  The task's completion report is pure capacity bookkeeping; only a task that
  dies *before* its ack (killed mid-run) is applied by the producer, as a
  retryable `{:error, _}`, from the `:DOWN` fallback. A single periodic timer
  drives polling; finishing a job triggers an immediate top-up dispatch without
  stacking extra timers, and `PgQueue.Notifier` can nudge the producer
  out-of-band.

  With `fifo: true`, claiming goes through `PgQueue.Pgmq.read_grouped_head/3`
  instead of plain reads: at most one message per `x-pgmq-group` is in flight,
  and a group whose head is snoozed or backing off holds the whole group — the
  strict per-group FIFO of pgmq's FIFO queues.
  """

  use GenServer

  require Logger

  alias PgQueue.Pgmq

  @doc false
  def child_spec(opts) do
    queue = Keyword.fetch!(opts, :queue)

    %{
      id: {__MODULE__, queue},
      start: {__MODULE__, :start_link, [opts]}
    }
  end

  def start_link(opts) do
    GenServer.start_link(__MODULE__, opts)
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

    # Advertise under the queue key so PgQueue.Notifier can look this producer
    # up and nudge it on a fresh insert. `child_specs/0` starts the registry
    # ahead of the producers, so it is always up in a running system. A queue
    # runs one producer per instance: when another one holds the key (a queue
    # PgQueue.Discovery started while its producer was restarting), stand down.
    case Registry.register(PgQueue.Registry, {:producer, queue}, nil) do
      {:ok, _owner} -> init_state(queue, opts)
      {:error, {:already_registered, _pid}} -> :ignore
    end
  end

  defp init_state(queue, opts) do
    fifo = Keyword.get(opts, :fifo, false)
    # A queue PgQueue.Discovery started: its owner may drop it at any time, so
    # nothing here may create it.
    runtime = Keyword.get(opts, :runtime, false)

    if fifo, do: ensure_fifo_index(queue, create: not runtime)

    state = %{
      queue: queue,
      fifo: fifo,
      runtime: runtime,
      concurrency: Keyword.get(opts, :concurrency, 1),
      poll_interval: Keyword.get(opts, :poll_interval, 1_000),
      job_timeout: Keyword.get(opts, :job_timeout, 300),
      # task ref => the Job it is running
      running: %{}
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

  # An out-of-band nudge (PgQueue.Notifier, or dispatch itself after
  # discarding an undecodable message): dispatch now, but do not schedule
  # another timer — the periodic :poll loop stays the only timer owner.
  def handle_info(:notify, state), do: {:noreply, dispatch(state)}

  # A job task finished. It already applied its own outcome
  # (`PgQueue.execute_claimed/2`) before replying, so the report is pure
  # capacity bookkeeping: free the slot and top up — never apply again here.
  def handle_info({ref, _outcome}, state) when is_map_key(state.running, ref) do
    Process.demonitor(ref, [:flush])
    {_job, running} = Map.pop(state.running, ref)
    {:noreply, dispatch(%{state | running: running})}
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
    {:noreply, dispatch(%{state | running: running})}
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
      # back up. Nudge ourselves — the same wake-up the notifier sends — so
      # the jobs behind it are claimed now rather than on the next poll tick.
      if discarded?, do: send(self(), :notify)

      %{state | running: running}
    else
      state
    end
  end

  # The producers of the queues started at runtime share one supervisor and
  # its restart budget, so one of them crashing on every read (a queue it may
  # not read, or any of them while the database is away) would stop them all.
  # A failed read is an empty one here: the next poll tries again.
  defp safe_claim(%{runtime: true} = state, capacity) do
    claim(state, capacity)
  rescue
    error ->
      Logger.warning("PgQueue: could not read #{state.queue}: #{Exception.message(error)}")
      []
  end

  defp safe_claim(state, capacity), do: claim(state, capacity)

  defp claim(%{fifo: true} = state, capacity),
    do: Pgmq.read_grouped_head(state.queue, state.job_timeout, capacity)

  defp claim(state, capacity), do: Pgmq.read(state.queue, state.job_timeout, capacity)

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

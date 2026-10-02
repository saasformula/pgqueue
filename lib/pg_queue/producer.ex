defmodule PgQueue.Producer do
  @moduledoc """
  Polls a single pgmq queue and dispatches claimed jobs to their workers.

  Concurrency is bounded by `:concurrency`: the producer never has more than that
  many jobs running at once. Each job runs in a monitored task under
  `PgQueue.TaskSupervisor`, so a job crash can never take the producer down — the
  outcome (success / cancel / retry / discard) is applied by
  `PgQueue.apply_result/3` when the task reports back. A single periodic timer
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

  @impl true
  def init(opts) do
    queue = Keyword.fetch!(opts, :queue)
    fifo = Keyword.get(opts, :fifo, false)

    # Advertise under the queue key so PgQueue.Notifier can look this producer
    # up and nudge it on a fresh insert. `child_specs/0` starts the registry
    # ahead of the producers, so it is always up in a running system.
    _ = Registry.register(PgQueue.Registry, {:producer, queue}, nil)

    if fifo, do: ensure_fifo_index(queue)

    state = %{
      queue: queue,
      fifo: fifo,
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

  # An out-of-band nudge (PgQueue.Notifier): dispatch now, but do not schedule
  # another timer — the periodic :poll loop stays the only timer owner.
  def handle_info(:notify, state), do: {:noreply, dispatch(state)}

  # A job task finished and reported its normalized outcome.
  def handle_info({ref, result}, state) when is_map_key(state.running, ref) do
    Process.demonitor(ref, [:flush])
    {job, running} = Map.pop(state.running, ref)
    safe_apply_result(state.queue, job, result)
    {:noreply, dispatch(%{state | running: running})}
  end

  # A job task went down abnormally before reporting (e.g. it was killed).
  # `run_job/1` traps ordinary failures, so this is rare — treat it as an error
  # so the job still retries or discards.
  def handle_info({:DOWN, ref, :process, _pid, reason}, state)
      when is_map_key(state.running, ref) do
    {job, running} = Map.pop(state.running, ref)
    safe_apply_result(state.queue, job, {:error, {:down, reason}})
    {:noreply, dispatch(%{state | running: running})}
  end

  def handle_info(_msg, state), do: {:noreply, state}

  # Claims up to the free capacity and starts a task per claimed job. Nothing
  # else re-enters dispatch between wake-ups: it runs only on the poll tick,
  # on a notifier nudge, and on each finished task's report (the top-up).
  defp dispatch(state) do
    capacity = state.concurrency - map_size(state.running)

    if capacity > 0 do
      {running, discarded} =
        state
        |> claim(capacity)
        |> Enum.reduce({state.running, 0}, fn message, {acc, discarded} ->
          case PgQueue.safe_decode(state.queue, message) do
            {:ok, job} ->
              task =
                Task.Supervisor.async_nolink(PgQueue.TaskSupervisor, PgQueue, :run_job, [job])

              {Map.put(acc, task.ref, job), discarded}

            # A malformed message would raise again on every future claim:
            # crashing here would wipe `running` (orphaning every in-flight
            # job's result) and re-claim the same message after each restart,
            # forever. Archive it as discarded and keep the producer alive.
            {:error, error} ->
              PgQueue.discard_undecodable(state.queue, message, error)
              {acc, discarded + 1}
          end
        end)

      state = %{state | running: running}

      # A discarded message started no task, so no completion top-up will
      # re-enter dispatch for the jobs queued behind it — with the notify
      # nudge already consumed, they would sit until the next poll tick
      # despite the free capacity. Dispatch again now instead. The recursion
      # terminates: it only runs when this pass discarded something, and a
      # discarded message cannot be claimed again (archived — or, if archiving
      # failed, invisible until its visibility timeout).
      if discarded > 0, do: dispatch(state), else: state
    else
      state
    end
  end

  defp claim(%{fifo: true} = state, capacity),
    do: Pgmq.read_grouped_head(state.queue, state.job_timeout, capacity)

  defp claim(state, capacity), do: Pgmq.read(state.queue, state.job_timeout, capacity)

  # Losing this DDL race to a concurrently-booting node is harmless — the index
  # is IF NOT EXISTS — and fifo reads work (slower) without it.
  defp ensure_fifo_index(queue) do
    Pgmq.create_fifo_index(queue)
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

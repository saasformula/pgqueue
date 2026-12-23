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
  out. That includes the jobs a stopped queue was still finishing. A job that
  finished first keeps its outcome. A producer that crashes, or whose queue
  was dropped, leaves its jobs running: they acknowledge themselves.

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
  nothing; the jobs it is running finish. Once its queue is stopped on this
  node (`PgQueue.stop_queue/2`) it claims nothing either, and exits when the
  last of them is done.
  """

  use GenServer

  require Logger

  alias PgQueue.Config
  alias PgQueue.Pgmq
  alias PgQueue.QueueManager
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
  # at runtime, including one still finishing its jobs after a stop; `[]`
  # while `PgQueue.Registry` is not running.
  @spec running_queues() :: [PgQueue.Pgmq.queue()]
  def running_queues do
    Registry.select(PgQueue.Registry, [{{{:producer, :"$1"}, :_, :_}, [], [:"$1"]}])
  rescue
    ArgumentError -> []
  end

  @impl true
  def init(opts) do
    # After a crash, the options and the stop may be newer than what the
    # supervisor starts it with.
    {status, opts} = QueueManager.current(opts)

    state = %{
      queue: Keyword.fetch!(opts, :queue),
      # Whether the queue is stopped here: claim nothing, exit once idle.
      draining: status == :stopped,
      # task ref => {task pid, the Job it is running}
      running: %{},
      poll_timer: nil,
      # Whether a :claim is waiting in the inbox (`queue_claim/1`).
      claim_queued: false
    }

    # No query in here: `PgQueue.QueueManager` waits for it, and would keep
    # every other start and stop on this node waiting too.
    {:ok, configure(state, opts), {:continue, :poll}}
  end

  defp configure(state, opts) do
    Map.merge(state, %{
      fifo: Keyword.get(opts, :fifo, false),
      # A queue the config does not name: its owner may drop it at any time, so
      # nothing here may create it.
      runtime: Keyword.get(opts, :runtime, false),
      concurrency: Keyword.get(opts, :concurrency, 1),
      poll_interval: Keyword.get(opts, :poll_interval, Config.fetch!(:poll_interval)),
      job_timeout: Keyword.get(opts, :job_timeout, Config.fetch!(:job_timeout)),
      heartbeat: Keyword.get(opts, :heartbeat, Config.fetch!(:heartbeat))
    })
  end

  # Restarted while its queue was stopping: the jobs it ran before the crash
  # acknowledge themselves, so there is nothing to wait for.
  @impl true
  def handle_continue(:poll, %{draining: true} = state), do: {:stop, :normal, state}

  def handle_continue(:poll, state) do
    ensure_fifo_index(state)

    # So a shutdown runs terminate/2, which releases the running jobs. Only
    # from here on, before the first claim: a shutdown need not wait for the
    # index.
    Process.flag(:trap_exit, true)
    {:noreply, state |> dispatch() |> schedule_poll()}
  end

  @impl true
  def handle_info(:poll, state), do: {:noreply, state |> dispatch() |> schedule_poll()}

  # The queue was stopped on this node.
  def handle_info(:drain, state), do: continue(%{state | draining: true})

  # The queue no longer exists, so its running jobs have no message to hand
  # back: they run on, on their own.
  def handle_info(:dropped, state), do: {:stop, :normal, %{state | running: %{}}}

  # It was started again before the running jobs finished, maybe with other
  # options, which apply from now on: hence the new timer. A timer that has
  # fired already has its :poll waiting here, which sets the next one.
  def handle_info({:reopen, opts}, %{fifo: had_index?} = state) do
    state = configure(%{state | draining: false}, opts)
    # Even an index that is there waits for the queue's open transactions, and
    # with it a shutdown, too long to release the running jobs.
    unless had_index?, do: ensure_fifo_index(state)
    pending? = state.poll_timer != nil and Process.cancel_timer(state.poll_timer) == false
    continue(if pending?, do: state, else: schedule_poll(state))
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
    {_task, running} = Map.pop(state.running, ref)
    continue(%{state | running: running})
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
    continue(%{state | running: running})
  end

  # Exits are trapped for the shutdown alone (its supervisor's never comes
  # here): any other linked process still takes the producer down with it.
  # That is `PgQueue.Registry`, which would come back without this producer's
  # name, leaving it running where neither a stop nor the notifier finds it.
  def handle_info({:EXIT, _pid, reason}, state) when reason != :normal,
    do: {:stop, reason, state}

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

  # After a slot was freed, or the queue stopped or started: claim, or while
  # draining exit once idle. That exit, like a dropped queue's, is a normal
  # one, and takes the queue's supervisor down (see `PgQueue.QueueManager`).
  defp continue(%{draining: true, running: running} = state) when running == %{},
    do: {:stop, :normal, state}

  defp continue(%{draining: true} = state), do: {:noreply, state}
  defp continue(state), do: {:noreply, queue_claim(state)}

  # Claims up to the free capacity and starts a task per claimed job.
  defp dispatch(%{draining: true} = state), do: state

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
      # back up. Wake ourselves, so the jobs behind it are claimed now rather
      # than on the next poll tick.
      state = %{state | running: running}
      if discarded?, do: queue_claim(state), else: state
    else
      state
    end
  end

  # Wakes the producer to claim for the slots freed so far and the messages
  # the notifier reported, unless a wake-up is already waiting in its inbox.
  # The :claim goes to the back, behind every result already there, so one read
  # claims for all the slots they free, and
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
  # it, only spend the queue's restart budget, which a database outage would
  # use up within seconds, leaving the queue down until `PgQueue.QueueManager`'s
  # next check.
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
    vt = Queues.claim_seconds(state.job_timeout)
    Pgmq.read_grouped_head(state.queue, vt, capacity, unless_paused: true)
  end

  defp claim(state, capacity) do
    vt = Queues.claim_seconds(state.job_timeout)
    Pgmq.read(state.queue, vt, capacity, unless_paused: true)
  end

  # Each renewal hides the job for as long as its first claim did.
  defp heartbeat_opts(%{heartbeat: nil}), do: []

  defp heartbeat_opts(state),
    do: [heartbeat: state.heartbeat, claim: Queues.claim_seconds(state.job_timeout)]

  # Losing this DDL race to a concurrently-booting node is harmless — the index
  # is IF NOT EXISTS — and fifo reads work (slower) without it. It waits for
  # every open transaction that wrote to the queue.
  defp ensure_fifo_index(%{fifo: false}), do: :ok

  defp ensure_fifo_index(state) do
    Pgmq.create_fifo_index(state.queue, create: not state.runtime)
  rescue
    error ->
      Logger.warning("PgQueue: could not create fifo index on #{state.queue}: #{inspect(error)}")
  end

  defp safe_apply_result(queue, job, result) do
    PgQueue.apply_result(queue, job, result)
  rescue
    error ->
      Logger.error("PgQueue: apply_result failed for msg_id=#{job.id}: #{inspect(error)}")
  end

  defp schedule_poll(state),
    do: %{state | poll_timer: Process.send_after(self(), :poll, state.poll_interval)}
end

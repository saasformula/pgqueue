defmodule PgQueue.Discovery do
  @moduledoc """
  Reads the queues created at runtime whose name matches a prefix entry in the
  `queues:` config, such as `workflows: [prefix: "wf_", concurrency: 5]`.

  `PgQueue.child_specs/0` starts it only when the config has a prefix entry,
  after `PgQueue.QueueSupervisor` and under one supervisor with it. It lists
  the database's queues (`PgQueue.Pgmq.list_queues/0`) at boot and every
  `:queue_scan_interval` (30 seconds by default), and:

    * starts every matching queue this instance does not run yet: a
      supervisor of the queue's own under `PgQueue.QueueSupervisor`, running
      a `PgQueue.Producer` with the options of the longest matching prefix. A
      queue that has an exact entry is left to the producer `child_specs/0`
      started for it, and a name pgqueue cannot use
      (`PgQueue.Pgmq.valid_name?/1`) is skipped;
    * stops a queue that is no longer listed, because it was dropped.

  A queue's supervisor restarts its producer after a crash, within OTP's
  default budget of 3 restarts in 5 seconds. A queue that crashes more often
  than that stops alone: the other queues, `PgQueue.QueueSupervisor` and the
  host's supervisors never see it, and the next scan starts it again. A queue
  that keeps failing is tried again at every scan, and its producer's crash
  reports name it.

  `PgQueue.Pgmq.create/1` also sends the new queue's name on
  `PgQueue.Pgmq.queue_created_channel/0`. With `notify: true` the
  `PgQueue.Notifier` hands it to `queue_created/1`, so a queue created on one
  instance is read on all of them within milliseconds. The scan stays as the
  fallback, and it finds queues created in raw SQL.

  Which queues this process runs is read from its supervisor's children and
  `PgQueue.Registry` on every scan rather than kept in its state, so restarting
  it never starts a queue twice. Should `PgQueue.QueueSupervisor` go down all
  the same, this process restarts after it, and its first scan starts every
  queue again. It tells the notifier (with `notify: true`) about each queue it
  starts or stops, so the notifier LISTENs on the queue's insert channel; the
  `PgQueue.Pruner` trims the archive of every queue that has a producer.
  """

  use GenServer

  require Logger

  alias PgQueue.Config
  alias PgQueue.Notifier
  alias PgQueue.Pgmq
  alias PgQueue.Producer
  alias PgQueue.Queues

  @supervisor PgQueue.QueueSupervisor

  def start_link(opts) do
    GenServer.start_link(__MODULE__, opts, name: __MODULE__)
  end

  @doc """
  Starts `queue` now if it matches a prefix entry and this instance does not
  run it yet. The notifier calls it when a queue is created; it does nothing
  when discovery is not running.
  """
  @spec queue_created(String.t()) :: :ok
  def queue_created(queue) do
    if pid = Process.whereis(__MODULE__), do: send(pid, {:queue_created, queue})
    :ok
  end

  @impl true
  def init(opts) do
    state = %{
      queues: Keyword.fetch!(opts, :queues),
      scan_interval: Keyword.get(opts, :scan_interval, Config.fetch!(:queue_scan_interval)),
      poll_interval: Keyword.get(opts, :poll_interval, Config.fetch!(:poll_interval)),
      job_timeout: Keyword.get(opts, :job_timeout, Config.fetch!(:job_timeout)),
      notify: Keyword.get(opts, :notify, Config.fetch!(:notify))
    }

    {:ok, state, {:continue, :scan}}
  end

  @impl true
  def handle_continue(:scan, state) do
    scan(state)
    schedule(state.scan_interval)
    {:noreply, state}
  end

  @impl true
  def handle_info(:scan, state) do
    scan(state)
    schedule(state.scan_interval)
    {:noreply, state}
  end

  def handle_info({:queue_created, queue}, state) when is_binary(queue) do
    created(state, queue)
    {:noreply, state}
  end

  def handle_info(_msg, state), do: {:noreply, state}

  defp created(state, queue) do
    cond do
      not wanted?(state, queue) ->
        :ok

      # Created again under a name this instance still runs (dropped and
      # re-created between two scans): the producer carries on, but the new
      # table has no insert trigger yet.
      Map.has_key?(running(), queue) ->
        if state.notify, do: Notifier.add_queue(queue)

      exists?(queue) ->
        start_queue(state, queue)

      true ->
        :ok
    end
  catch
    # The supervisor is restarting; the scan that follows finds the queue.
    :exit, _reason -> :ok
  end

  # A failed scan (the database is down, say, or the supervisor restarting:
  # a call to it exits rather than raises) changes nothing: the producers
  # keep running and the next scan tries again.
  defp scan(state) do
    listed = MapSet.new(Pgmq.list_queues())
    running = running()

    for queue <- listed, wanted?(state, queue), not Map.has_key?(running, queue) do
      start_queue(state, queue)
    end

    for {queue, pid} <- running, not MapSet.member?(listed, queue) do
      stop_queue(state, queue, pid)
    end

    :ok
  rescue
    error -> Logger.warning("PgQueue.Discovery: scan failed: #{Exception.message(error)}")
  catch
    :exit, reason -> Logger.warning("PgQueue.Discovery: scan failed: #{inspect(reason)}")
  end

  # The notification is not proof: the queue may have been dropped since (in
  # the same transaction, even), and starting it would only set up a queue
  # that is gone.
  defp exists?(queue) do
    Pgmq.exists?(queue)
  rescue
    _error -> false
  end

  defp wanted?(state, queue) do
    Pgmq.valid_name?(queue) and not Queues.exact?(state.queues, queue) and
      Queues.prefix_match(state.queues, queue) != nil
  end

  # The queues this process started: its supervisor's live children, each a
  # queue's own supervisor, named by the key it registered.
  defp running do
    for {_id, pid, _type, _modules} <- DynamicSupervisor.which_children(@supervisor),
        is_pid(pid),
        {:runtime_queue, queue} <- Registry.keys(PgQueue.Registry, pid),
        into: %{},
        do: {queue, pid}
  end

  defp start_queue(state, queue) do
    opts = Queues.prefix_match(state.queues, queue)

    producer =
      {Producer,
       queue: queue,
       concurrency: opts[:concurrency],
       fifo: opts[:fifo],
       poll_interval: opts[:poll_interval] || state.poll_interval,
       job_timeout: state.job_timeout,
       runtime: true}

    case DynamicSupervisor.start_child(@supervisor, queue_supervisor(queue, producer)) do
      {:ok, _pid} ->
        if state.notify, do: Notifier.add_queue(queue)
        Logger.info("PgQueue.Discovery: started queue #{queue}")

      {:error, reason} ->
        Logger.warning("PgQueue.Discovery: could not start queue #{queue}: #{inspect(reason)}")
    end
  end

  # A supervisor of the queue's own, so its producer's crashes spend only its
  # own restart budget (OTP's default: 3 restarts in 5 seconds). Past it, the
  # supervisor stops; being temporary, it is neither restarted nor counted by
  # PgQueue.QueueSupervisor, so no other queue and no host supervisor notices,
  # and the next scan starts the queue again. Its name refuses a second start
  # of the same queue.
  defp queue_supervisor(queue, producer) do
    name = {:via, Registry, {PgQueue.Registry, {:runtime_queue, queue}}}

    %{
      id: queue,
      start: {Supervisor, :start_link, [[producer], [strategy: :one_for_one, name: name]]},
      type: :supervisor,
      restart: :temporary
    }
  end

  defp stop_queue(state, queue, pid) do
    _ = DynamicSupervisor.terminate_child(@supervisor, pid)
    if state.notify, do: Notifier.remove_queue(queue)
    Logger.info("PgQueue.Discovery: stopped queue #{queue}, which no longer exists")
  end

  defp schedule(interval), do: Process.send_after(self(), :scan, interval)
end

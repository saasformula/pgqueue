defmodule PgQueue.Discovery do
  @moduledoc """
  Runs the queues created at runtime whose name matches a prefix entry in the
  `queues:` config, such as `workflows: [prefix: "wf_", concurrency: 5]`.

  `PgQueue.child_specs/0` starts it when the config has a prefix entry. At
  boot and every `:queue_scan_interval` (30 s by default), it lists the
  database's queues, then:

    * starts each matching queue not running yet: a supervisor of its own
      under `PgQueue.QueueSupervisor`, running a `PgQueue.Producer` with the
      options of the longest matching prefix. It skips queues that have an
      exact entry, names `PgQueue.Pgmq.valid_name?/1` rejects and queues
      `PgQueue.stop_queue/2` stopped on this node;
    * stops each queue no longer listed (dropped), one
      `PgQueue.start_queue/2` started included.

  A queue's supervisor restarts its producer within OTP's default budget of 3
  restarts in 5 s. Past it, that queue stops alone, unseen by the other
  queues and the host's supervisors, until the next scan starts it again.

  With `notify: true`, `PgQueue.Notifier` passes each queue created by
  `PgQueue.Pgmq.create/1`, on any instance, to `queue_created/1`, so it runs
  within milliseconds; the scan stays the fallback, and finds queues created
  in raw SQL.

  Discovery only says which queues exist: the node's queue manager starts and
  stops them, and knows which already run, so a restart never starts a queue
  twice.
  """

  use GenServer

  require Logger

  alias PgQueue.Config
  alias PgQueue.Notifier
  alias PgQueue.Pause
  alias PgQueue.Pgmq
  alias PgQueue.QueueManager
  alias PgQueue.Queues

  def start_link(opts) do
    GenServer.start_link(__MODULE__, opts, name: __MODULE__)
  end

  @doc """
  Starts `queue` now if it matches a prefix entry and is not running yet.
  Called by the notifier; does nothing when discovery is not running.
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

      # Dropped and created again since the last scan: the producer carries
      # on, but the new table has no insert trigger yet.
      queue in QueueManager.running() ->
        if state.notify, do: Notifier.add_queue(queue)

      exists?(queue) ->
        start_queue(queue)

      true ->
        :ok
    end
  catch
    # The manager is restarting; the next scan finds the queue.
    :exit, _reason -> :ok
  end

  # A failed scan (database down, manager restarting) changes nothing: the
  # producers keep running and the next scan tries again.
  defp scan(state) do
    # Read before the list, so a queue created and started in between is not
    # taken for a dropped one.
    known = QueueManager.wanted()
    listed = MapSet.new(Pgmq.list_queues())
    ensure_pause_table()
    running = QueueManager.running()

    for queue <- listed, wanted?(state, queue), queue not in running do
      start_queue(queue)
    end

    # Asked again right before each stop: a queue dropped and created again
    # since the list was read is there, and one `PgQueue.start_queue/2` started
    # would not be started again.
    for queue <- known,
        queue not in listed,
        not Queues.exact?(state.queues, queue),
        not Pgmq.exists?(queue) do
      QueueManager.dropped(queue)
      Logger.info("PgQueue.Discovery: stopped queue #{queue}, which no longer exists")
    end

    :ok
  rescue
    error -> Logger.warning("PgQueue.Discovery: scan failed: #{Exception.message(error)}")
  catch
    :exit, reason -> Logger.warning("PgQueue.Discovery: scan failed: #{inspect(reason)}")
  end

  # Every claim reads `paused_queues`, and `PgQueue.Initializer` creates it only
  # for exact entries. A failure stops no queue: the next scan tries again.
  defp ensure_pause_table do
    Pause.ensure_table(Config.repo())
  rescue
    error ->
      Logger.warning(
        "PgQueue.Discovery: could not create #{Pause.table()}: #{Exception.message(error)}"
      )
  end

  # The notification is no proof: the queue may be gone already (dropped in
  # the same transaction, even).
  defp exists?(queue) do
    Pgmq.exists?(queue)
  rescue
    _error -> false
  end

  defp wanted?(state, queue) do
    Pgmq.valid_name?(queue) and not Queues.exact?(state.queues, queue) and
      Queues.prefix_match(state.queues, queue) != nil
  end

  # The manager logs what it starts, and a start that fails. A queue stopped on
  # this node stays stopped.
  defp start_queue(queue), do: QueueManager.run(queue)

  defp schedule(interval), do: Process.send_after(self(), :scan, interval)
end

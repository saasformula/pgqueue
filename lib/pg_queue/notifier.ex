defmodule PgQueue.Notifier do
  @moduledoc """
  LISTENs on each configured queue's pgmq notify channel and nudges that
  queue's `PgQueue.Producer` to dispatch immediately — so a fresh job (or one
  an extension just made visible) starts in milliseconds instead of waiting
  out the next poll tick. With notifications doing the heavy lifting,
  `:poll_interval` can be raised to a lazy rescue cadence and idle polling all
  but disappears.

  Enabled by `config :pgqueue, PgQueue, notify: true` (see
  `PgQueue.child_specs/0`). On boot it turns on pgmq's per-queue insert trigger
  (`PgQueue.Pgmq.enable_notify/2`, throttled to `:notify_throttle_ms`) and
  opens one dedicated `Postgrex.Notifications` connection built from the
  configured repo's connection options.

  It also LISTENs on each `PgQueue.Extension`'s `notify_channels/0` and hands
  their notifications to the extension's `handle_notification/2`.

  On `PgQueue.Pgmq.signal_channel/0` it hears the queues started and stopped on
  any node, this one included (`PgQueue.start_queue/2`, `stop_queue/2`), and
  passes them to this node's queue manager, which makes the change.

  Queues started at runtime join later. With `discovery: true` (the config has
  a prefix entry) it LISTENs on `PgQueue.Pgmq.queue_created_channel/0` and
  hands each new queue's name to `PgQueue.Discovery.queue_created/1`.
  `add_queue/1` is called for every queue started after boot, and
  `remove_queue/1` for every queue stopped. On boot it also covers every queue
  that already has a producer, and leaves out those stopped on this node, so a
  restart keeps both.

  Every minute it checks, in one query, that each covered queue still has its
  insert trigger and throttle row, and enables the ones that lost them: a
  database crash or a failover empties pgmq's unlogged throttle table, after
  which no insert would notify.

  Notifications are best-effort by design: the connection auto-reconnects, and
  producers keep polling regardless, so a dropped notification only costs the
  usual poll latency — never a lost job.
  """

  use GenServer

  require Logger

  alias PgQueue.Config
  alias PgQueue.Pgmq

  # Keys of a repo's config that a bare Postgrex connection understands.
  @conn_opt_keys ~w(hostname host port database username password ssl ssl_opts
                    socket socket_dir parameters connect_timeout)a

  @queue_created_channel Pgmq.queue_created_channel()
  @signal_channel Pgmq.signal_channel()

  # How often to check that every covered queue still notifies (ms).
  @refresh_interval 60_000

  def start_link(opts) do
    GenServer.start_link(__MODULE__, opts, name: __MODULE__)
  end

  @doc """
  Turns on `queue`'s insert trigger and LISTENs on its channel, for a queue
  started after boot. For a queue already covered it only makes sure the
  trigger is (still) there, which a queue dropped and created again needs.
  Does nothing for a queue that no longer exists, or when the notifier is not
  running.
  """
  @spec add_queue(Pgmq.queue()) :: :ok
  def add_queue(queue), do: GenServer.cast(__MODULE__, {:add_queue, queue})

  @doc "Stops LISTENing on `queue`'s channel, for a queue stopped on this node."
  @spec remove_queue(Pgmq.queue()) :: :ok
  def remove_queue(queue), do: GenServer.cast(__MODULE__, {:remove_queue, queue})

  @impl true
  def init(opts) do
    configured = Keyword.fetch!(opts, :queues)

    queues =
      (configured ++ PgQueue.Producer.running_queues())
      |> Enum.uniq_by(&to_string/1)
      |> Enum.reject(&PgQueue.QueueManager.stopped?/1)

    state = %{
      queues: queues,
      # The queues from the config. The others were started at runtime, and
      # may be dropped at any time: nothing here may create one of those.
      configured: MapSet.new(configured, &to_string/1),
      throttle_ms: Keyword.get(opts, :throttle_ms, Config.fetch!(:notify_throttle_ms)),
      sync_connect: Keyword.get(opts, :sync_connect, false),
      refresh_interval: Keyword.get(opts, :refresh_interval, @refresh_interval),
      discovery: Keyword.get(opts, :discovery, false),
      channels: Map.new(queues, fn queue -> {Pgmq.notify_channel(queue), queue} end),
      extension_channels: extension_channels(Keyword.get(opts, :extensions, [])),
      conn: nil,
      # channel => the LISTEN's ref, to UNLISTEN a queue that stops
      listens: %{},
      # channel => the ref of a LISTEN that could not be dropped yet, because
      # the connection was down (see unlisten_stale/1)
      stale: %{}
    }

    {:ok, state, {:continue, :setup}}
  end

  @impl true
  def handle_continue(:setup, state) do
    Enum.each(state.queues, fn queue ->
      create? = MapSet.member?(state.configured, to_string(queue))
      enable_notify(queue, state.throttle_ms, create: create?)
    end)

    # `auto_reconnect` makes the notifications connection self-healing: it
    # re-establishes every listen after a drop, and `sync_connect: false`
    # (the default) lets this process boot even while the database is
    # unreachable. Validation scripts pass `sync_connect: true` to know the
    # subscription is live before inserting.
    {:ok, conn} =
      conn_opts()
      |> Keyword.merge(auto_reconnect: true, sync_connect: state.sync_connect)
      |> Postgrex.Notifications.start_link()

    created = if state.discovery, do: [@queue_created_channel], else: []

    channels =
      Map.keys(state.channels) ++
        Map.keys(state.extension_channels) ++ [@signal_channel | created]

    listens = Map.new(channels, fn channel -> {channel, listen(conn, channel)} end)
    Enum.each(state.queues, &nudge/1)
    schedule_refresh(state.refresh_interval)

    {:noreply, %{state | conn: conn, listens: listens}}
  end

  @impl true
  def handle_cast({:add_queue, queue}, state) do
    channel = Pgmq.notify_channel(queue)

    # Also for a queue already covered: knowing its channel is no proof that
    # the trigger is there. A queue dropped and created again has a new table
    # without one, and an earlier attempt may have failed. It costs one query
    # when the trigger is in place.
    case enable_notify(queue, state.throttle_ms, create: false) do
      # Dropped before this cast was handled: nothing to cover, and the
      # queue must not be created again.
      :absent ->
        {:noreply, state}

      _enabled_or_failed ->
        # A LISTEN still waiting to be dropped is this queue's again.
        {kept, stale} = Map.pop(state.stale, channel)

        listens =
          Map.put_new_lazy(state.listens, channel, fn -> kept || listen(state.conn, channel) end)

        nudge(queue)

        state = %{
          state
          | channels: Map.put(state.channels, channel, queue),
            listens: listens,
            stale: stale
        }

        {:noreply, unlisten_stale(state)}
    end
  end

  def handle_cast({:remove_queue, queue}, state) do
    channel = Pgmq.notify_channel(queue)
    {ref, listens} = Map.pop(state.listens, channel)
    stale = if ref, do: Map.put(state.stale, channel, ref), else: state.stale

    state = %{
      state
      | channels: Map.delete(state.channels, channel),
        listens: listens,
        stale: stale
    }

    {:noreply, unlisten_stale(state)}
  end

  @impl true
  def handle_info({:notification, _pid, _ref, channel, payload}, state)
      when is_map_key(state.extension_channels, channel) do
    extension = Map.fetch!(state.extension_channels, channel)
    dispatch(extension, channel, payload)
    {:noreply, state}
  end

  # The connection reconnects by itself, so nothing else tells this process
  # that the database crashed or failed over and took the throttle rows (an
  # unlogged table) with it, after which no insert notifies. One query finds
  # the covered queues in that state; each is enabled again and its producer
  # woken for what it missed.
  def handle_info(:refresh, state) do
    refresh(state)
    schedule_refresh(state.refresh_interval)
    {:noreply, state}
  end

  def handle_info({:notification, _pid, _ref, @queue_created_channel, queue}, state) do
    PgQueue.Discovery.queue_created(queue)
    {:noreply, state}
  end

  def handle_info({:notification, _pid, _ref, @signal_channel, payload}, state) do
    PgQueue.QueueManager.signal(payload)
    {:noreply, state}
  end

  def handle_info({:notification, _pid, _ref, channel, _payload}, state) do
    if queue = Map.get(state.channels, channel), do: nudge(queue)
    {:noreply, state}
  end

  def handle_info(_msg, state), do: {:noreply, state}

  # Wakes `queue`'s producer. Also sent once a queue's LISTEN starts (at boot,
  # or for a queue added later): a job inserted before its insert trigger or
  # its LISTEN was in place notified nobody, and would otherwise wait for the
  # next poll.
  defp nudge(queue) do
    case Registry.lookup(PgQueue.Registry, {:producer, queue}) do
      [{pid, _value} | _rest] -> send(pid, :notify)
      [] -> :ok
    end
  rescue
    # No registry (a notifier started on its own, as in tests).
    ArgumentError -> :ok
  end

  defp refresh(%{channels: channels, throttle_ms: throttle_ms}) do
    for name <- Map.values(channels) |> Pgmq.notify_disabled() do
      queue = Map.get(channels, Pgmq.notify_channel(name))
      enable_notify(queue, throttle_ms, create: false)
      nudge(queue)
    end

    :ok
  rescue
    error ->
      Logger.warning("PgQueue.Notifier: refresh failed: #{Exception.message(error)}")
  end

  defp schedule_refresh(interval), do: Process.send_after(self(), :refresh, interval)

  # Drops the LISTENs of the queues that stopped, only while the connection is
  # up. Unlike a listen, Postgrex sends an unlisten whatever the connection's
  # state, and one sent during a reconnect kills the connection process, and
  # this one with it. Until it is back they wait here (a notification on a
  # channel no queue has is ignored) for the next queue added or removed.
  defp unlisten_stale(%{stale: stale} = state) when map_size(stale) == 0, do: state

  defp unlisten_stale(state) do
    if connected?(state.conn) do
      Enum.each(state.stale, fn {_channel, ref} ->
        Postgrex.Notifications.unlisten(state.conn, ref)
      end)

      %{state | stale: %{}}
    else
      state
    end
  end

  # Postgrex has no call for this: read it off the connection process, and
  # take anything unexpected (a busy process, another state shape) as down.
  defp connected?(conn) do
    match?({_statem_state, %{state: {_mod, %{connected: true}}}}, :sys.get_state(conn, 1_000))
  catch
    :exit, _reason -> false
  end

  defp listen(conn, channel) do
    case Postgrex.Notifications.listen(conn, channel) do
      {:ok, ref} -> ref
      {:eventually, ref} -> ref
    end
  end

  defp extension_channels(extensions) do
    for extension <- extensions,
        PgQueue.Extension.exports?(extension, :notify_channels, 0),
        channel <- extension.notify_channels(),
        into: %{},
        do: {channel, extension}
  end

  # An extension's failure must not take the queue wake-ups down with it.
  defp dispatch(extension, channel, payload) do
    extension.handle_notification(channel, payload)
  rescue
    error ->
      Logger.warning(
        "PgQueue.Notifier: #{inspect(extension)} failed on #{channel}: #{inspect(error)}"
      )
  end

  # The trigger DDL can race with another node booting at the same moment;
  # losing that race is harmless (the winner installed the same trigger), and
  # producers poll either way.
  defp enable_notify(queue, throttle_ms, opts) do
    Pgmq.enable_notify(queue, throttle_ms, opts)
  rescue
    error ->
      Logger.warning(
        "PgQueue.Notifier: could not enable insert notify on #{queue}: #{inspect(error)}"
      )

      :error
  end

  # The repo's connection options, for a bare Postgrex connection. A repo
  # configured via `:url` keeps it unparsed in `config/0`, so expand it the
  # same way Ecto does — otherwise the notifications connection would silently
  # point at the driver defaults (wrong database, no notifications).
  defp conn_opts do
    config = Config.repo().config()

    parsed_url =
      case Keyword.get(config, :url) do
        nil -> []
        url -> Ecto.Repo.Supervisor.parse_url(url)
      end

    config
    |> Keyword.take(@conn_opt_keys)
    |> Keyword.merge(Keyword.take(parsed_url, @conn_opt_keys))
  end
end

defmodule PgQueue.Notifier do
  @moduledoc """
  LISTENs on each configured queue's pgmq notify channel and nudges that
  queue's `PgQueue.Producer` to dispatch immediately — so a fresh job (or a
  `PgQueue.Workflow` dependent the engine just woke) starts in milliseconds
  instead of waiting out the next poll tick. With notifications doing the
  heavy lifting, `:poll_interval` can be raised to a lazy rescue cadence and
  idle polling all but disappears.

  Enabled by `config :pgqueue, PgQueue, notify: true` (see
  `PgQueue.child_specs/0`). On boot it turns on pgmq's per-queue insert trigger
  (`PgQueue.Pgmq.enable_notify/2`, throttled to `:notify_throttle_ms`) and
  opens one dedicated `Postgrex.Notifications` connection built from the
  configured repo's connection options.

  It also listens on `PgQueue.Workflow.event_channel/0` and pushes each
  committed workflow event to that workflow's subscribers
  (`PgQueue.Workflow.subscribe/1`).

  Notifications are best-effort by design: the connection auto-reconnects, and
  producers keep polling regardless, so a dropped notification only costs the
  usual poll latency — never a lost job. Workflow events stay readable with
  `PgQueue.Workflow.events/2` either way.
  """

  use GenServer

  require Logger

  alias PgQueue.Pgmq

  # Keys of a repo's config that a bare Postgrex connection understands.
  @conn_opt_keys ~w(hostname host port database username password ssl ssl_opts
                    socket socket_dir parameters connect_timeout)a

  def start_link(opts) do
    GenServer.start_link(__MODULE__, opts, name: __MODULE__)
  end

  @impl true
  def init(opts) do
    queues = Keyword.fetch!(opts, :queues)

    state = %{
      queues: queues,
      throttle_ms: Keyword.get(opts, :throttle_ms, 250),
      sync_connect: Keyword.get(opts, :sync_connect, false),
      channels: Map.new(queues, fn queue -> {Pgmq.notify_channel(queue), queue} end),
      workflow_channel: PgQueue.Workflow.event_channel()
    }

    {:ok, state, {:continue, :setup}}
  end

  @impl true
  def handle_continue(:setup, state) do
    Enum.each(state.queues, fn queue ->
      enable_notify(queue, state.throttle_ms)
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

    Enum.each([state.workflow_channel | Map.keys(state.channels)], fn channel ->
      case Postgrex.Notifications.listen(conn, channel) do
        {:ok, _ref} -> :ok
        {:eventually, _ref} -> :ok
      end
    end)

    {:noreply, state}
  end

  @impl true
  def handle_info(
        {:notification, _pid, _ref, channel, payload},
        %{workflow_channel: channel} = state
      ) do
    dispatch_workflow_event(payload)
    {:noreply, state}
  end

  def handle_info({:notification, _pid, _ref, channel, _payload}, state) do
    with queue when not is_nil(queue) <- Map.get(state.channels, channel),
         [{pid, _value} | _rest] <- Registry.lookup(PgQueue.Registry, {:producer, queue}) do
      send(pid, :notify)
    else
      _no_producer_or_unknown_channel -> :ok
    end

    {:noreply, state}
  end

  def handle_info(_msg, state), do: {:noreply, state}

  # A subscriber-side failure (the event fetch hitting a database blip) must
  # not take the queue wake-ups down with it; subscribers can catch up with
  # PgQueue.Workflow.events/2.
  defp dispatch_workflow_event(payload) do
    PgQueue.Workflow.__dispatch_event__(payload)
  rescue
    error ->
      Logger.warning("PgQueue.Notifier: could not dispatch workflow event: #{inspect(error)}")
  end

  # The trigger DDL can race with another node booting at the same moment;
  # losing that race is harmless (the winner installed the same trigger), and
  # producers poll either way.
  defp enable_notify(queue, throttle_ms) do
    Pgmq.enable_notify(queue, throttle_ms)
  rescue
    error ->
      Logger.warning(
        "PgQueue.Notifier: could not enable insert notify on #{queue}: #{inspect(error)}"
      )
  end

  # The repo's connection options, for a bare Postgrex connection. A repo
  # configured via `:url` keeps it unparsed in `config/0`, so expand it the
  # same way Ecto does — otherwise the notifications connection would silently
  # point at the driver defaults (wrong database, no notifications).
  defp conn_opts do
    config = repo().config()

    parsed_url =
      case Keyword.get(config, :url) do
        nil -> []
        url -> Ecto.Repo.Supervisor.parse_url(url)
      end

    config
    |> Keyword.take(@conn_opt_keys)
    |> Keyword.merge(Keyword.take(parsed_url, @conn_opt_keys))
  end

  defp repo do
    :pgqueue
    |> Application.get_env(PgQueue, [])
    |> Keyword.fetch!(:repo)
  end
end

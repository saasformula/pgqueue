defmodule PgQueue.Web.Router do
  @moduledoc """
  Mounts the dashboard in a host's Phoenix router.

      defmodule MyAppWeb.Router do
        use Phoenix.Router
        import PgQueue.Web.Router

        scope "/admin" do
          pipe_through [:browser, :require_admin]

          pgqueue_dashboard "/jobs"
        end
      end

  The dashboard needs what any LiveView does: a pipeline that fetches the
  session and protects from forgery (the usual `:browser` one), and the
  endpoint's LiveView socket (`socket "/live", Phoenix.LiveView.Socket`).
  It renders in its own root layout and brings its own CSS and JavaScript,
  so the host's assets are not involved. Keep it behind the host's own
  authentication: anyone who reaches it can see every job's args.

  ## Options

    * `:as` - the name of the live session and its routes (default
      `:pgqueue_dashboard`). Give each one its own when mounting the
      dashboard more than once.
    * `:resolver` - a `PgQueue.Web.Resolver`, which decides who may do what
      (default `PgQueue.Web.Resolver`: everyone may do everything).
    * `:on_mount` - more `Phoenix.LiveView.on_mount/1` hooks, run before the
      dashboard's own (for example the host's own authentication).
    * `:socket_path` - the endpoint's LiveView socket path (default `"/live"`).
    * `:transport` - `"websocket"` (default) or `"longpoll"`.
  """

  @transports ~w(websocket longpoll)

  @doc "Mounts the dashboard at `path`. See the moduledoc for the options."
  defmacro pgqueue_dashboard(path, opts \\ []) do
    opts =
      if Macro.quoted_literal?(opts),
        do: Macro.prewalk(opts, &expand_alias(&1, __CALLER__)),
        else: opts

    quote bind_quoted: [path: path, opts: opts] do
      prefix = Phoenix.Router.scoped_path(__MODULE__, path)

      scope path, alias: false, as: false do
        import Phoenix.Router, only: [get: 4]
        import Phoenix.LiveView.Router, only: [live: 4, live_session: 3]

        {session_name, session_opts, route_opts} = PgQueue.Web.Router.__options__(prefix, opts)

        get "/css-:md5", PgQueue.Web.Assets, :css, as: :"#{session_name}_asset"
        get "/js-:md5", PgQueue.Web.Assets, :js, as: :"#{session_name}_asset"

        live_session session_name, session_opts do
          live "/", PgQueue.Web.JobsLive, :index, route_opts
          live "/jobs/:queue/:id", PgQueue.Web.JobsLive, :show, route_opts
          live "/queues", PgQueue.Web.QueuesLive, :index, route_opts
          live "/cron", PgQueue.Web.CronLive, :index, route_opts
        end
      end
    end
  end

  defp expand_alias({:__aliases__, _, _} = alias, env),
    do: Macro.expand(alias, %{env | function: {:pgqueue_dashboard, 2}})

  defp expand_alias(other, _env), do: other

  @doc false
  def __options__(prefix, opts) do
    resolver = Keyword.get(opts, :resolver, PgQueue.Web.Resolver)
    socket_path = Keyword.get(opts, :socket_path, "/live")
    transport = Keyword.get(opts, :transport, "websocket")
    session_name = Keyword.get(opts, :as, :pgqueue_dashboard)

    unless is_atom(resolver) do
      raise ArgumentError, ":resolver must be a module, got: #{inspect(resolver)}"
    end

    unless transport in @transports do
      raise ArgumentError,
            ":transport must be one of #{inspect(@transports)}, got: #{inspect(transport)}"
    end

    session_opts = [
      on_mount: List.wrap(Keyword.get(opts, :on_mount, [])) ++ [PgQueue.Web.Authentication],
      session: {__MODULE__, :__session__, [prefix, resolver, socket_path, transport]},
      root_layout: {PgQueue.Web.Layouts, :root}
    ]

    {session_name, session_opts, [as: session_name]}
  end

  @doc false
  # Runs on the HTTP request that loads the dashboard, so the resolver reads
  # the user off the conn (the host's authentication put it there).
  def __session__(conn, prefix, resolver, socket_path, transport) do
    %{
      "prefix" => String.trim_trailing(prefix, "/"),
      "resolver" => resolver,
      "user" => resolver.resolve_user(conn),
      "socket_path" => socket_path,
      "transport" => transport
    }
  end
end

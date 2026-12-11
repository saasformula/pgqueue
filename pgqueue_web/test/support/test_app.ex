defmodule PgQueue.Web.TestRepo do
  @moduledoc false
  # The suite's own repo, pointed at a local test database (config/test.exs).
  use Ecto.Repo, otp_app: :pgqueue_web, adapter: Ecto.Adapters.Postgres
end

defmodule PgQueue.Web.TestWorker do
  @moduledoc false
  # Does what its args say, so a test can drive a job to any outcome.
  use PgQueue.Worker, queue: :web_default, max_attempts: 3

  @impl true
  def perform(%PgQueue.Job{args: %{"result" => "error"}}), do: {:error, :boom}
  def perform(%PgQueue.Job{args: %{"result" => "cancel"}}), do: {:cancel, :not_needed}
  def perform(%PgQueue.Job{args: %{"result" => "discard"}}), do: {:discard, :bad_input}
  def perform(%PgQueue.Job{}), do: :ok
end

defmodule PgQueue.Web.TestResolver do
  @moduledoc false
  # Access by the session's "role": "admin" all, "viewer" read only, none
  # forbidden.
  use PgQueue.Web.Resolver

  @impl true
  def resolve_user(conn), do: Plug.Conn.get_session(conn, "role")

  @impl true
  def resolve_access("admin"), do: :all
  def resolve_access("viewer"), do: :read_only
  def resolve_access(_nobody), do: {:forbidden, "/login"}

  @impl true
  def resolve_refresh(_user), do: :off
end

defmodule PgQueue.Web.TestRouter do
  @moduledoc false
  use Phoenix.Router

  import PgQueue.Web.Router

  pipeline :browser do
    plug :fetch_session
    plug :protect_from_forgery
  end

  scope "/" do
    pipe_through :browser

    pgqueue_dashboard "/pgqueue"
  end

  scope "/admin" do
    pipe_through :browser

    pgqueue_dashboard "/jobs", as: :restricted, resolver: PgQueue.Web.TestResolver
  end
end

defmodule PgQueue.Web.TestEndpoint do
  @moduledoc false
  use Phoenix.Endpoint, otp_app: :pgqueue_web

  @session_options [store: :cookie, key: "_pgqueue_web", signing_salt: "pgqueue_web"]

  socket "/live", Phoenix.LiveView.Socket, websocket: [connect_info: [session: @session_options]]

  plug Plug.Session, @session_options
  plug PgQueue.Web.TestRouter
end

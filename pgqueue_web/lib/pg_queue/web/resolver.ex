defmodule PgQueue.Web.Resolver do
  @moduledoc """
  Decides who sees the dashboard and what they may do there.

  A resolver is a module given to `pgqueue_dashboard/2` with `resolver:`.
  `use PgQueue.Web.Resolver` gives every callback its default, so define
  only the ones to change:

      defmodule MyAppWeb.PgQueueResolver do
        use PgQueue.Web.Resolver

        @impl true
        def resolve_user(conn), do: conn.assigns[:current_user]

        @impl true
        def resolve_access(%{admin?: true}), do: :all
        def resolve_access(%{}), do: :read_only
        def resolve_access(nil), do: {:forbidden, "/login"}
      end

  This module is also a resolver itself, the default: no user, and full
  access for everyone who reaches the route (the host's pipeline guards it).

  The user is resolved on the HTTP request and travels to the LiveView in
  its signed (not encrypted) session: return what access needs, not a whole
  record with secrets on it.
  """

  @typedoc """
  `:all` may act on jobs and queues; `:read_only` may only look;
  `{:forbidden, path}` is redirected to `path`.
  """
  @type access :: :all | :read_only | {:forbidden, String.t()}

  @typedoc "Seconds between refreshes, or `:off`."
  @type refresh :: 1 | 2 | 5 | 15 | :off

  @doc "Reads the current user off the conn that loads the dashboard."
  @callback resolve_user(Plug.Conn.t()) :: term()

  @doc "What `user` may do."
  @callback resolve_access(user :: term()) :: access()

  @doc "How often the pages refresh until the user picks another interval."
  @callback resolve_refresh(user :: term()) :: refresh()

  defmacro __using__(_opts) do
    quote do
      @behaviour PgQueue.Web.Resolver

      @impl true
      def resolve_user(_conn), do: nil

      @impl true
      def resolve_access(_user), do: :all

      @impl true
      def resolve_refresh(_user), do: 5

      defoverridable resolve_user: 1, resolve_access: 1, resolve_refresh: 1
    end
  end

  @behaviour __MODULE__

  @impl true
  def resolve_user(_conn), do: nil

  @impl true
  def resolve_access(_user), do: :all

  @impl true
  def resolve_refresh(_user), do: 5
end

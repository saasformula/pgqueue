defmodule PgQueue.Web.Authentication do
  @moduledoc false
  # The dashboard's own on_mount hook, last in its live session. It asks the
  # resolver what the session's user may do and redirects the forbidden,
  # puts what every page needs in the assigns (the root layout reads them on
  # the HTTP render too), and runs the live refresh: every `refresh` seconds
  # the page gets `:pgqueue_tick` and reloads its data.

  import Phoenix.Component, only: [assign: 2, assign: 3]
  import Phoenix.LiveView

  @refreshes [1, 2, 5, 15]

  def on_mount(:default, _params, session, socket) do
    resolver = Map.fetch!(session, "resolver")
    user = Map.get(session, "user")

    case resolver.resolve_access(user) do
      {:forbidden, path} ->
        {:halt, redirect(socket, to: path)}

      access when access in [:all, :read_only] ->
        socket =
          socket
          |> assign(
            prefix: Map.fetch!(session, "prefix"),
            socket_path: Map.fetch!(session, "socket_path"),
            transport: Map.fetch!(session, "transport"),
            user: user,
            access: access,
            refresh: refresh(socket, resolver, user),
            tick_timer: nil
          )
          |> attach_hook(:pgqueue_refresh, :handle_event, &handle_refresh/3)
          |> attach_hook(:pgqueue_tick, :handle_info, &handle_tick/2)

        {:cont, if(connected?(socket), do: schedule(socket), else: socket)}
    end
  end

  # The interval the user picked last (kept in the browser's localStorage
  # and sent on every join, see priv/static/app.js), else the resolver's.
  defp refresh(socket, resolver, user) do
    stored = if connected?(socket), do: get_connect_params(socket)["refresh"]
    parse_refresh(stored) || resolver.resolve_refresh(user)
  end

  defp handle_refresh("pgqueue:refresh", %{"refresh" => value}, socket) do
    case parse_refresh(value) do
      nil ->
        {:halt, socket}

      refresh ->
        socket =
          socket
          |> assign(:refresh, refresh)
          |> push_event("pgqueue:store", %{refresh: value})
          |> schedule()

        {:halt, socket}
    end
  end

  defp handle_refresh(_event, _params, socket), do: {:cont, socket}

  # Reschedules, then lets the page's own handle_info/2 reload.
  defp handle_tick(:pgqueue_tick, socket), do: {:cont, schedule(socket)}
  defp handle_tick(_message, socket), do: {:cont, socket}

  defp schedule(socket) do
    if timer = socket.assigns.tick_timer, do: Process.cancel_timer(timer)

    timer =
      case socket.assigns.refresh do
        :off -> nil
        seconds -> Process.send_after(self(), :pgqueue_tick, seconds * 1_000)
      end

    assign(socket, :tick_timer, timer)
  end

  @doc false
  def parse_refresh("off"), do: :off

  def parse_refresh(value) when is_binary(value) do
    case Integer.parse(value) do
      {seconds, ""} when seconds in @refreshes -> seconds
      _other -> nil
    end
  end

  def parse_refresh(_missing), do: nil

  @doc false
  def refreshes, do: @refreshes
end

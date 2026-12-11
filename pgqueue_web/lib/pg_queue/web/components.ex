defmodule PgQueue.Web.Components do
  @moduledoc false
  # The page shell and the small pieces every page shares.

  use Phoenix.Component

  alias PgQueue.Web.Authentication
  alias PgQueue.Web.Format

  attr :page, :atom, required: true
  attr :prefix, :string, required: true
  attr :refresh, :any, required: true
  attr :flash, :map, default: %{}
  attr :access, :atom, default: :all
  slot :inner_block, required: true

  def shell(assigns) do
    ~H"""
    <header class="pq-header">
      <.link navigate={@prefix <> "/"} class="pq-logo">
        <span class="pq-logo-mark">Q</span> PgQueue
      </.link>
      <nav class="pq-nav">
        <.link navigate={@prefix <> "/"} class={@page == :jobs && "active"}>Jobs</.link>
        <.link navigate={@prefix <> "/queues"} class={@page == :queues && "active"}>Queues</.link>
        <.link navigate={@prefix <> "/cron"} class={@page == :cron && "active"}>Cron</.link>
      </nav>
      <div class="pq-header-end">
        <span :if={@access == :read_only} class="pq-tag">Read only</span>
        <form class="pq-refresh" phx-change="pgqueue:refresh" id="pq-refresh">
          <span class={["pq-live-dot", @refresh == :off && "off"]} title="Live refresh"></span>
          <select name="refresh" class="pq-select" aria-label="Refresh interval">
            <option
              :for={seconds <- Authentication.refreshes()}
              value={seconds}
              selected={@refresh == seconds}
            >
              Every {seconds}s
            </option>
            <option value="off" selected={@refresh == :off}>Paused</option>
          </select>
        </form>
        <span class="pq-node pq-mono" title="This node">{node()}</span>
      </div>
    </header>
    <main class="pq-main">
      {render_slot(@inner_block)}
    </main>
    <.flash_group flash={@flash} />
    """
  end

  attr :flash, :map, required: true

  def flash_group(assigns) do
    ~H"""
    <div
      :for={{kind, message} <- @flash}
      :if={kind in ["info", "error"]}
      id={"pq-flash-#{kind}"}
      class={["pq-flash", kind]}
      role="alert"
      phx-click="lv:clear-flash"
      phx-value-key={kind}
    >
      {message}
    </div>
    """
  end

  attr :state, :string, required: true

  def state_badge(assigns) do
    ~H"""
    <span class={["pq-badge", "state-#{@state}"]}>{@state}</span>
    """
  end

  attr :at, DateTime, default: nil
  attr :now, DateTime, required: true

  def time(assigns) do
    ~H"""
    <time
      :if={@at}
      datetime={DateTime.to_iso8601(@at)}
      title={Format.timestamp(@at)}
      class="pq-nowrap"
    >
      {Format.relative(@at, @now)}
    </time>
    <span :if={!@at} class="pq-faint">—</span>
    """
  end

  attr :title, :string, required: true
  attr :body, :string, default: nil

  def empty(assigns) do
    ~H"""
    <div class="pq-empty">
      <strong>{@title}</strong>
      <span :if={@body}>{@body}</span>
    </div>
    """
  end
end

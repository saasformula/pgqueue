defmodule PgQueue.Web.QueuesLive do
  @moduledoc false
  # Every queue: how it is configured, which nodes run it, its jobs by
  # state, and pause/resume when pgqueue supports it.

  use Phoenix.LiveView

  import PgQueue.Web.Components

  alias PgQueue.Web.Format
  alias PgQueue.Web.Queues

  @columns ~w(available scheduled executing retryable completed discarded cancelled)

  @impl true
  def mount(_params, _session, socket) do
    {:ok, socket |> assign(page_title: "Queues", pausable: Queues.pausable?()) |> load()}
  end

  defp load(socket), do: assign(socket, queues: Queues.list(), now: DateTime.utc_now())

  @impl true
  def handle_info(:pgqueue_tick, socket), do: {:noreply, load(socket)}

  @impl true
  def handle_event(_event, _params, %{assigns: %{access: :read_only}} = socket),
    do: {:noreply, put_flash(socket, :error, "This dashboard is read only for you.")}

  def handle_event(event, %{"queue" => queue}, socket) when event in ["pause", "resume"] do
    result = if event == "pause", do: Queues.pause(queue), else: Queues.resume(queue)

    socket =
      case result do
        :ok ->
          put_flash(
            socket,
            :info,
            "#{if event == "pause", do: "Paused", else: "Resumed"} #{queue}."
          )

        {:error, reason} ->
          put_flash(socket, :error, "Could not #{event} #{queue}: #{inspect(reason)}")
      end

    {:noreply, load(socket)}
  end

  def handle_event(_event, _params, socket), do: {:noreply, socket}

  @impl true
  def render(assigns) do
    assigns = assign(assigns, :columns, @columns)

    ~H"""
    <.shell page={:queues} prefix={@prefix} refresh={@refresh} flash={@flash} access={@access}>
      <h1 class="pq-page-title">
        Queues <small>{length(@queues)} in the database or the config</small>
      </h1>
      <section class="pq-card">
        <div class="pq-table-wrap">
          <table :if={@queues != []} class="pq-table">
            <thead>
              <tr>
                <th>Queue</th>
                <th class="num">Limit</th>
                <th>Nodes</th>
                <th :for={state <- @columns} class="num">{Format.state(state)}</th>
                <th :if={@pausable}>Status</th>
              </tr>
            </thead>
            <tbody>
              <tr :for={queue <- @queues} id={"queue-#{queue.name}"}>
                <td>
                  <div class="pq-stack">
                    <.link navigate={jobs_path(@prefix, queue.name, nil)} class="pq-queue-name">
                      {queue.name}
                    </.link>
                    <span class="pq-inline">
                      <span
                        class={["pq-tag", queue.kind == :configured && "accent"]}
                        title={kind_title(queue.kind)}
                      >
                        {queue.kind}
                      </span>
                      <span
                        :if={queue.fifo}
                        class="pq-tag"
                        title="Strict FIFO claiming, one job in flight per chain partition"
                      >fifo</span>
                      <span
                        :if={queue.job_timeout}
                        class="pq-tag"
                        title="Claim visibility timeout (job_timeout)"
                      >
                        timeout {Format.millis(queue.job_timeout)}
                      </span>
                    </span>
                  </div>
                </td>
                <td class="num">{queue.concurrency || "—"}</td>
                <td>
                  <div :if={queue.nodes != []} class="pq-stack">
                    <span :for={node <- queue.nodes} class="pq-mono pq-muted">{node}</span>
                  </div>
                  <span
                    :if={queue.nodes == []}
                    class={["pq-faint", queue.kind != :unmanaged && "pq-tag warn"]}
                  >
                    {if queue.kind == :unmanaged, do: "—", else: "not running"}
                  </span>
                </td>
                <td :for={state <- @columns} class={["num", queue.counts[state] == 0 && "zero"]}>
                  <.link navigate={jobs_path(@prefix, queue.name, state)}>
                    {Format.count(queue.counts[state])}
                  </.link>
                </td>
                <td :if={@pausable}>
                  <div class="pq-inline">
                    <span :if={queue.paused} class="pq-tag warn">paused</span>
                    <span :if={!queue.paused} class="pq-tag">running</span>
                    <button
                      :if={@access == :all and !queue.paused}
                      class="pq-btn sm"
                      phx-click="pause"
                      phx-value-queue={queue.name}
                      data-confirm={"Pause #{queue.name} on every node? Running jobs finish; no new ones start."}
                    >
                      Pause
                    </button>
                    <button
                      :if={@access == :all and queue.paused}
                      class="pq-btn sm primary"
                      phx-click="resume"
                      phx-value-queue={queue.name}
                    >
                      Resume
                    </button>
                  </div>
                </td>
              </tr>
            </tbody>
          </table>
          <.empty
            :if={@queues == []}
            title="No queues"
            body="Configure queues: under config :pgqueue, PgQueue."
          />
        </div>
      </section>
    </.shell>
    """
  end

  defp kind_title(:configured), do: "An exact entry of the queues: config"
  defp kind_title(:discovered), do: "Created at runtime, run by a prefix entry"
  defp kind_title(:unmanaged), do: "In the database, but no queues: entry runs it"

  defp jobs_path(prefix, queue, nil), do: "#{prefix}/?" <> URI.encode_query(queue: queue)

  defp jobs_path(prefix, queue, state),
    do: "#{prefix}/?" <> URI.encode_query(state: state, queue: queue)
end

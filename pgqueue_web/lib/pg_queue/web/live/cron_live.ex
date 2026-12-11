defmodule PgQueue.Web.CronLive do
  @moduledoc false
  # The configured crontab: each entry's schedule, worker, last enqueue and
  # next run.

  use Phoenix.LiveView

  import PgQueue.Web.Components

  alias PgQueue.Web.Crons
  alias PgQueue.Web.Format

  @impl true
  def mount(_params, _session, socket) do
    {:ok, socket |> assign(page_title: "Cron", timezone: Crons.timezone()) |> load()}
  end

  defp load(socket) do
    now = DateTime.utc_now()
    entries = Crons.list(now)
    assign(socket, now: now, entries: entries, others: Crons.others(entries))
  end

  @impl true
  def handle_info(:pgqueue_tick, socket), do: {:noreply, load(socket)}

  # The page has no events of its own: ignore a forged one.
  @impl true
  def handle_event(_event, _params, socket), do: {:noreply, socket}

  @impl true
  def render(assigns) do
    ~H"""
    <.shell page={:cron} prefix={@prefix} refresh={@refresh} flash={@flash} access={@access}>
      <h1 class="pq-page-title">
        Cron <small>{length(@entries)} entries, read in {@timezone}</small>
      </h1>
      <section class="pq-card">
        <div class="pq-table-wrap">
          <table :if={@entries != []} class="pq-table">
            <thead>
              <tr>
                <th>Schedule</th>
                <th>Worker</th>
                <th>Queue</th>
                <th class="num">Last enqueued</th>
                <th class="num">Next</th>
              </tr>
            </thead>
            <tbody>
              <tr :for={entry <- @entries} id={"cron-#{:erlang.phash2(entry.name)}"}>
                <td><code>{entry.schedule}</code></td>
                <td>
                  <div class="pq-worker">{entry.worker}</div>
                  <div :if={entry.args != %{}} class="pq-args">{Format.preview(entry.args)}</div>
                </td>
                <td><span class="pq-mono">{entry.queue || "—"}</span></td>
                <td class="num"><.time at={entry.last_enqueued_at} now={@now} /></td>
                <td class="num">
                  <.time :if={entry.next_at} at={entry.next_at} now={@now} />
                  <span :if={!entry.next_at} class="pq-faint">over a week away</span>
                </td>
              </tr>
            </tbody>
          </table>
          <.empty
            :if={@entries == []}
            title="No crontab"
            body="Schedule jobs with crontab: under config :pgqueue, PgQueue."
          />
        </div>
      </section>

      <section :if={@others != []} class="pq-card pq-gap">
        <div class="pq-toolbar">
          <span class="pq-muted">
            Other schedules in cron_enqueuing: entries since removed, or a library's own scheduler
          </span>
        </div>
        <table class="pq-table">
          <thead>
            <tr>
              <th>Name</th>
              <th class="num">Last enqueued</th>
            </tr>
          </thead>
          <tbody>
            <tr :for={{name, fired_at} <- @others}>
              <td><code>{name}</code></td>
              <td class="num"><.time at={fired_at} now={@now} /></td>
            </tr>
          </tbody>
        </table>
      </section>
    </.shell>
    """
  end
end

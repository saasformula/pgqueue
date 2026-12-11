defmodule PgQueue.Web.JobsLive do
  @moduledoc false
  # The jobs of every queue by state (`:index`), and one job (`:show`).
  # The list's state, queue, search and length live in the URL, so a view
  # can be linked to and survives a reload.

  use Phoenix.LiveView

  import PgQueue.Web.Components

  alias PgQueue.Web.Format
  alias PgQueue.Web.Jobs

  @default_state "executing"
  @actions ~w(run_now retry cancel delete)
  @page 20
  @max_limit 500

  @impl true
  def mount(_params, _session, socket) do
    {:ok, assign(socket, now: DateTime.utc_now(), selected: MapSet.new())}
  end

  @impl true
  def handle_params(params, _uri, %{assigns: %{live_action: :show}} = socket) do
    with queue when is_binary(queue) <- params["queue"],
         {id, ""} <- Integer.parse(params["id"] || "") do
      {:noreply, socket |> assign(queue: queue, id: id) |> load_job()}
    else
      _invalid ->
        {:noreply, assign(socket, queue: params["queue"], id: nil, job: nil, attempts: [])}
    end
  end

  def handle_params(params, _uri, socket) do
    state = if params["state"] in Jobs.states(), do: params["state"], else: @default_state

    limit =
      case Integer.parse(params["limit"] || "") do
        {n, ""} when n > 0 -> min(n, @max_limit)
        _default -> @page
      end

    socket =
      socket
      |> assign(
        state: state,
        queue: blank_to_nil(params["queue"]),
        search: params["search"] || "",
        limit: limit,
        page_title: Format.state(state)
      )
      |> then(
        &assign(&1, :filters, Map.take(&1.assigns, [:prefix, :state, :queue, :search, :limit]))
      )
      |> load_list()

    {:noreply, socket}
  end

  # ── Data ──

  defp load_list(socket) do
    %{state: state, queue: queue, search: search, limit: limit} = socket.assigns
    counts = Jobs.counts()
    jobs = Jobs.list(state, queue, search, limit)
    keys = MapSet.new(jobs, &key/1)

    assign(socket,
      now: DateTime.utc_now(),
      counts: counts,
      totals: Jobs.totals(if(queue, do: Map.take(counts, [queue]), else: counts)),
      jobs: jobs,
      selected: MapSet.intersection(socket.assigns.selected, keys)
    )
  end

  defp load_job(socket) do
    case Jobs.get(socket.assigns.queue, socket.assigns.id) do
      nil ->
        assign(socket,
          now: DateTime.utc_now(),
          job: nil,
          attempts: [],
          page_title: "Job not found"
        )

      job ->
        assign(socket,
          now: DateTime.utc_now(),
          job: job,
          attempts: Jobs.attempts(job),
          page_title: "#{job.worker} ##{job.id}"
        )
    end
  end

  @impl true
  def handle_info(:pgqueue_tick, %{assigns: %{live_action: :show}} = socket),
    do: {:noreply, load_job(socket)}

  def handle_info(:pgqueue_tick, socket), do: {:noreply, load_list(socket)}

  # ── Events ──

  @impl true
  def handle_event("search", %{"search" => search}, socket) do
    {:noreply,
     push_patch(socket, to: list_path(socket.assigns.filters, search: search, limit: nil))}
  end

  def handle_event("more", _params, socket) do
    to = list_path(socket.assigns.filters, limit: socket.assigns.limit + @page)
    {:noreply, push_patch(socket, to: to)}
  end

  def handle_event("toggle", %{"key" => key}, socket) do
    selected = socket.assigns.selected

    selected =
      if MapSet.member?(selected, key),
        do: MapSet.delete(selected, key),
        else: MapSet.put(selected, key)

    {:noreply, assign(socket, :selected, selected)}
  end

  def handle_event("toggle_all", _params, socket) do
    all = MapSet.new(socket.assigns.jobs, &key/1)
    selected = if MapSet.equal?(socket.assigns.selected, all), do: MapSet.new(), else: all
    {:noreply, assign(socket, :selected, selected)}
  end

  def handle_event("clear_selection", _params, socket),
    do: {:noreply, assign(socket, :selected, MapSet.new())}

  def handle_event(_action_event, _params, %{assigns: %{access: :read_only}} = socket),
    do: {:noreply, put_flash(socket, :error, "This dashboard is read only for you.")}

  def handle_event("bulk", %{"action" => action}, socket) when action in @actions do
    action = String.to_existing_atom(action)
    jobs = Enum.filter(socket.assigns.jobs, &MapSet.member?(socket.assigns.selected, key(&1)))
    results = Enum.map(jobs, &Jobs.apply_action(action, &1))

    socket
    |> assign(:selected, MapSet.new())
    |> put_flash(flash_kind(results), summary(action, results))
    |> load_list()
    |> then(&{:noreply, &1})
  end

  def handle_event("act", %{"action" => action}, %{assigns: %{job: job}} = socket)
      when action in @actions and job != nil do
    action = String.to_existing_atom(action)
    result = Jobs.apply_action(action, job)
    socket = put_flash(socket, flash_kind([result]), summary(action, [result]))

    case {action, result} do
      {action, :ok} when action in [:delete, :retry] ->
        state = if action == :retry, do: "available", else: job.state
        to = list_path(%{prefix: socket.assigns.prefix}, state: state, queue: job.queue)
        {:noreply, push_navigate(socket, to: to)}

      _other ->
        {:noreply, load_job(socket)}
    end
  end

  # A stale page (the job is gone) or a forged event: nothing to do.
  def handle_event(_event, _params, socket), do: {:noreply, socket}

  defp flash_kind(results),
    do: if(Enum.all?(results, &(&1 == :ok)), do: :info, else: :error)

  defp summary(action, results) do
    done = Enum.count(results, &(&1 == :ok))
    left = length(results) - done
    verb = %{run_now: "Ran now", retry: "Retried", cancel: "Cancelled", delete: "Deleted"}[action]

    case {done, left} do
      {0, 0} ->
        "No jobs selected."

      {done, 0} ->
        "#{verb} #{jobs(done)}."

      {0, left} ->
        "Nothing done: #{jobs(left)} had changed state since the page loaded."

      {done, left} ->
        "#{verb} #{jobs(done)}; #{jobs(left)} had changed state and were left alone."
    end
  end

  defp jobs(1), do: "1 job"
  defp jobs(n), do: "#{n} jobs"

  # ── Paths ──

  defp list_path(assigns, overrides) do
    params =
      [
        state: Map.get(assigns, :state),
        queue: Map.get(assigns, :queue),
        search: Map.get(assigns, :search),
        limit: if(Map.get(assigns, :limit) not in [nil, @page], do: Map.get(assigns, :limit))
      ]
      |> Keyword.merge(overrides)
      |> Enum.reject(fn {_key, value} -> value in [nil, ""] end)

    case params do
      [] -> assigns.prefix <> "/"
      params -> assigns.prefix <> "/?" <> URI.encode_query(params)
    end
  end

  defp job_path(prefix, job), do: "#{prefix}/jobs/#{job.queue}/#{job.id}"

  defp key(job), do: "#{job.queue}:#{job.id}"

  defp blank_to_nil(""), do: nil
  defp blank_to_nil(value), do: value

  # ── Render ──

  @impl true
  def render(%{live_action: :show} = assigns) do
    ~H"""
    <.shell page={:jobs} prefix={@prefix} refresh={@refresh} flash={@flash} access={@access}>
      <.link
        navigate={list_path(%{prefix: @prefix}, state: @job && @job.state, queue: @queue)}
        class="pq-back"
      >
        ← Jobs
      </.link>
      <div :if={!@job} class="pq-card">
        <.empty
          title="Job not found"
          body="It completed with ack: :delete or :ignore, was deleted or pruned, or its queue is gone."
        />
      </div>
      <.job_detail :if={@job} job={@job} attempts={@attempts} now={@now} access={@access} />
    </.shell>
    """
  end

  def render(assigns) do
    ~H"""
    <.shell page={:jobs} prefix={@prefix} refresh={@refresh} flash={@flash} access={@access}>
      <div class="pq-layout">
        <aside class="pq-sidebar">
          <div class="pq-card pq-side">
            <h4 class="pq-side-title">States</h4>
            <ul class="pq-side-list">
              <li :for={state <- Jobs.states()}>
                <.link
                  patch={list_path(@filters, state: state, limit: nil)}
                  class={[@state == state && "active", "state-#{state}"]}
                >
                  <span class="pq-dot"></span>
                  <span class="pq-label">{Format.state(state)}</span>
                  <span class="pq-count">{Format.count(@totals[state])}</span>
                </.link>
              </li>
            </ul>
          </div>
          <div class="pq-card pq-side">
            <h4 class="pq-side-title">Queues</h4>
            <ul class="pq-side-list pq-queue-list">
              <li>
                <.link patch={list_path(@filters, queue: nil, limit: nil)} class={!@queue && "active"}>
                  <span class="pq-label">All queues</span>
                  <span class="pq-count">{Format.count(all_count(@counts, @state))}</span>
                </.link>
              </li>
              <li :for={{queue, by_state} <- Enum.sort(@counts)}>
                <.link
                  patch={list_path(@filters, queue: queue, limit: nil)}
                  class={@queue == queue && "active"}
                >
                  <span class="pq-label pq-mono">{queue}</span>
                  <span class="pq-count">{Format.count(by_state[@state])}</span>
                </.link>
              </li>
            </ul>
          </div>
        </aside>

        <section class="pq-card">
          <div class="pq-toolbar">
            <form class="pq-search" phx-change="search" phx-submit="search" id="pq-search">
              <input
                type="search"
                name="search"
                value={@search}
                class="pq-input"
                placeholder="Search: worker:Mailer args.user_id:42 id:17 queue:default or any text"
                phx-debounce="300"
                autocomplete="off"
              />
            </form>
          </div>

          <div :if={@access == :all and MapSet.size(@selected) > 0} class="pq-bulk">
            <span>{MapSet.size(@selected)} selected</span>
            <button class="pq-btn link sm" phx-click="clear_selection">Clear</button>
            <span class="pq-spacer"></span>
            <.action_buttons state={@state} event="bulk" count={MapSet.size(@selected)} />
          </div>

          <div class="pq-table-wrap">
            <table :if={@jobs != []} class="pq-table">
              <thead>
                <tr>
                  <th :if={@access == :all} class="check">
                    <input
                      type="checkbox"
                      class="pq-check"
                      phx-click="toggle_all"
                      checked={MapSet.size(@selected) == length(@jobs)}
                      aria-label="Select all"
                    />
                  </th>
                  <th>Job</th>
                  <th>Queue</th>
                  <th class="num">Attempt</th>
                  <th class="num">{time_heading(@state)}</th>
                </tr>
              </thead>
              <tbody>
                <tr
                  :for={job <- @jobs}
                  id={"job-#{job.queue}-#{job.id}"}
                  class={MapSet.member?(@selected, key(job)) && "selected"}
                >
                  <td :if={@access == :all} class="check">
                    <input
                      type="checkbox"
                      class="pq-check"
                      phx-click="toggle"
                      phx-value-key={key(job)}
                      checked={MapSet.member?(@selected, key(job))}
                      aria-label={"Select job #{job.id}"}
                    />
                  </td>
                  <td class="pq-job-cell">
                    <div class="pq-inline">
                      <.link navigate={job_path(@prefix, job)} class="pq-worker">{job.worker}</.link>
                      <span class="pq-faint">#{job.id}</span>
                      <span :if={job.group} class="pq-tag" title="Chain partition">{job.group}</span>
                    </div>
                    <div class="pq-args" title={Format.preview(job.args, 2_000)}>
                      {Format.preview(job.args)}
                    </div>
                  </td>
                  <td><span class="pq-mono">{job.queue}</span></td>
                  <td class="num">
                    {job.attempt}<span class="pq-faint">/{job.max_attempts || "?"}</span>
                  </td>
                  <td class="num"><.job_time job={job} now={@now} /></td>
                </tr>
              </tbody>
            </table>
            <.empty
              :if={@jobs == []}
              title={"No #{@state} jobs"}
              body={if @search != "", do: "Nothing matches the search.", else: nil}
            />
          </div>

          <div :if={@jobs != []} class="pq-table-foot">
            <span>Showing {length(@jobs)} of {Format.count(@totals[@state])}</span>
            <button :if={length(@jobs) >= @limit and @limit < 500} class="pq-btn sm" phx-click="more">
              Show more
            </button>
          </div>
        </section>
      </div>
    </.shell>
    """
  end

  defp all_count(counts, state), do: counts |> Map.values() |> Enum.map(& &1[state]) |> Enum.sum()

  defp time_heading("available"), do: "Waiting"
  defp time_heading(state) when state in ~w(scheduled retryable), do: "Runs"
  defp time_heading("executing"), do: "Running"
  defp time_heading(_finished), do: "Finished"

  attr :job, :map, required: true
  attr :now, DateTime, required: true

  defp job_time(%{job: %{state: "available"}} = assigns) do
    ~H"""
    <span title={Format.timestamp(@job.scheduled_at)}>
      {Format.duration(max(DateTime.diff(@now, @job.scheduled_at), 0))}
    </span>
    """
  end

  defp job_time(%{job: %{state: state}} = assigns) when state in ~w(scheduled retryable) do
    ~H"""
    <.time at={@job.scheduled_at} now={@now} />
    """
  end

  defp job_time(%{job: %{state: "executing"}} = assigns) do
    ~H"""
    <span title={Format.timestamp(@job.attempted_at)}>
      {if @job.attempted_at,
        do: Format.duration(max(DateTime.diff(@now, @job.attempted_at), 0)),
        else: "—"}
    </span>
    """
  end

  defp job_time(assigns) do
    ~H"""
    <.time at={@job.finished_at} now={@now} />
    """
  end

  attr :state, :string, required: true
  attr :event, :string, required: true
  attr :count, :integer, default: 1

  defp action_buttons(assigns) do
    ~H"""
    <div class="pq-btn-group">
      <button
        :for={action <- Jobs.actions(@state)}
        class={["pq-btn sm", action in [:cancel, :delete] && "danger"]}
        phx-click={@event}
        phx-value-action={action}
        data-confirm={confirm(action, @state, @count)}
      >
        {label(action)}
      </button>
    </div>
    """
  end

  defp label(:run_now), do: "Run now"
  defp label(:retry), do: "Retry"
  defp label(:cancel), do: "Cancel"
  defp label(:delete), do: "Delete"

  defp confirm(:delete, _state, count),
    do: "Delete #{jobs(count)}? This cannot be undone."

  defp confirm(:cancel, "executing", count),
    do:
      "Cancel #{jobs(count)}? A run in progress is not stopped: it finishes, and its outcome is ignored."

  defp confirm(:cancel, _state, count), do: "Cancel #{jobs(count)}?"
  defp confirm(_action, _state, _count), do: nil

  attr :job, :map, required: true
  attr :attempts, :list, required: true
  attr :now, DateTime, required: true
  attr :access, :atom, required: true

  defp job_detail(assigns) do
    ~H"""
    <div class={["pq-card", "state-#{@job.state}"]}>
      <div class="pq-detail-head">
        <div>
          <h1 class="pq-detail-title">{@job.worker}</h1>
          <div class="pq-detail-sub">
            <.state_badge state={@job.state} />
            <span class="pq-mono">#{@job.id}</span>
            <span>on <span class="pq-mono">{@job.queue}</span></span>
          </div>
        </div>
        <.action_buttons :if={@access == :all} state={@job.state} event="act" />
      </div>

      <div class="pq-timeline">
        <div class="pq-step done">
          <div class="pq-step-label">Enqueued</div>
          <div class="pq-step-time"><.time at={@job.enqueued_at} now={@now} /></div>
          <div class="pq-step-sub">{Format.timestamp(@job.enqueued_at)}</div>
        </div>
        <div class={["pq-step", @job.scheduled_at && @job.state != "scheduled" && "done"]}>
          <div class="pq-step-label">
            {if @job.state in ~w(scheduled retryable), do: "Runs", else: "Visible"}
          </div>
          <div class="pq-step-time">
            <.time :if={@job.scheduled_at} at={@job.scheduled_at} now={@now} />
            <span :if={!@job.scheduled_at} class="pq-faint">—</span>
          </div>
          <div class="pq-step-sub">{Format.timestamp(@job.scheduled_at)}</div>
        </div>
        <div class={["pq-step", @job.attempted_at && "done"]}>
          <div class="pq-step-label">Attempted</div>
          <div class="pq-step-time"><.time at={@job.attempted_at} now={@now} /></div>
          <div class="pq-step-sub">
            {if @job.attempted_at, do: "attempt #{@job.attempt} of #{@job.max_attempts || "?"}"}
          </div>
        </div>
        <div class={["pq-step", @job.finished_at && "done"]}>
          <div class="pq-step-label">
            {if @job.finished_at, do: Format.state(@job.state), else: "Finished"}
          </div>
          <div class="pq-step-time"><.time at={@job.finished_at} now={@now} /></div>
          <div class="pq-step-sub">{Format.timestamp(@job.finished_at)}</div>
        </div>
      </div>

      <div class="pq-sections">
        <div>
          <div :if={@job.outcome["reason"]} class="pq-section">
            <h3>Reason</h3>
            <div class="pq-outcome">{@job.outcome["reason"]}</div>
          </div>
          <div class="pq-section">
            <h3>
              Args
              <button
                class="pq-btn link sm"
                id="pq-copy-args"
                phx-hook="Copy"
                data-copy={Format.pretty(@job.args)}
              >
                Copy
              </button>
            </h3>
            <pre class="pq-code">{Format.pretty(@job.args)}</pre>
          </div>
          <div :if={@job.meta != %{}} class="pq-section">
            <h3>Meta</h3>
            <pre class="pq-code">{Format.pretty(@job.meta)}</pre>
          </div>
          <div class="pq-section">
            <h3>Attempts</h3>
            <table :if={@attempts != []} class="pq-table">
              <thead>
                <tr>
                  <th class="num">Attempt</th>
                  <th>Result</th>
                  <th>Error</th>
                  <th class="num">At</th>
                </tr>
              </thead>
              <tbody>
                <tr :for={attempt <- @attempts}>
                  <td class="num">{attempt.attempt}</td>
                  <td>{attempt.result_kind}</td>
                  <td><span class="pq-mono">{attempt.error_kind || "—"}</span></td>
                  <td class="num"><.time at={attempt.inserted_at} now={@now} /></td>
                </tr>
              </tbody>
            </table>
            <p :if={@attempts == []} class="pq-muted">
              No failed, snoozed or crashed attempt recorded in worker_logs.
            </p>
          </div>
        </div>
        <div class="pq-aside">
          <div class="pq-section">
            <h3>Details</h3>
            <dl class="pq-dl">
              <dt>Queue</dt>
              <dd class="pq-mono">{@job.queue}</dd>
              <dt>Attempt</dt>
              <dd>{@job.attempt} / {@job.max_attempts || "?"}</dd>
              <dt>Acknowledgement</dt>
              <dd>{@job.ack}</dd>
              <dt :if={@job.group}>Chain partition</dt>
              <dd :if={@job.group} class="pq-mono">{@job.group}</dd>
              <dt :if={@job.outcome["attempts"]}>Attempts used</dt>
              <dd :if={@job.outcome["attempts"]}>{@job.outcome["attempts"]}</dd>
            </dl>
          </div>
        </div>
      </div>
    </div>
    """
  end
end

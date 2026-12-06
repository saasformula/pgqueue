defmodule PgQueue.Cron.Worker do
  @moduledoc """
  Runs the cron jobs an earlier pgqueue enqueued, so an upgrade loses none.

  `PgQueue.Cron` used to enqueue this builtin job on every node for each due
  entry, and the job claimed the minute as it ran. The scheduler now claims
  the minute as it enqueues, and enqueues the entry's own worker, so this
  module only runs jobs still queued from before an upgrade, or enqueued by
  nodes not yet upgraded during a rolling deploy. Both claim the same
  `cron_logs` row, so each minute still runs once, whichever version takes
  it. To be removed in a later release.

  Its args name the entry (`"name"`), its worker, its args and the minute
  (`"tick"`). Before running, the job claims the minute: the claim succeeds
  when the row's `fired_at` is behind the minute, or is that minute and was
  claimed by this same job (`claimed_by`: queue + message id), so a retry of
  the winning job runs again while the other copies return `:ok` without
  running. The entry's `perform/1` runs inline, and its result is this
  job's.
  """
  use PgQueue.Worker, queue: :default

  alias PgQueue.Config
  alias PgQueue.Job

  @impl true
  def perform(%Job{args: %{"name" => name, "tick" => tick} = args} = job) do
    {:ok, tick, _offset} = DateTime.from_iso8601(tick)

    case worker(args["worker"]) do
      {:ok, worker} ->
        if claim?(Config.repo(), name, tick, claimant(job)) do
          worker.perform(%{job | worker: worker, args: Map.get(args, "args", %{})})
        else
          :ok
        end

      :error ->
        {:discard, {:unknown_worker, args["worker"]}}
    end
  end

  defp worker(name) when is_binary(name) do
    module = String.to_existing_atom("Elixir." <> name)
    if Code.ensure_loaded?(module), do: {:ok, module}, else: :error
  rescue
    ArgumentError -> :error
  end

  defp worker(_name), do: :error

  defp claimant(%Job{queue: queue, id: id}), do: "#{queue}:#{id}"

  # Whether this job holds the entry's `tick`. The row lock lines up the
  # copies for the same minute: the first moves the row forward, the others,
  # once it commits, find it taken by another claimant — as does every copy
  # of a minute the scheduler already claimed.
  defp claim?(repo, name, tick, claimant) do
    %{num_rows: rows} =
      repo.query!(
        """
        INSERT INTO #{PgQueue.Cron.table()} AS log (name, fired_at, claimed_by) VALUES ($1, $2, $3)
        ON CONFLICT (name) DO UPDATE
          SET fired_at = excluded.fired_at, claimed_by = excluded.claimed_by
          WHERE log.fired_at < excluded.fired_at
             OR (log.fired_at = excluded.fired_at AND log.claimed_by = excluded.claimed_by)
        RETURNING 1
        """,
        [name, tick, claimant]
      )

    rows == 1
  end
end

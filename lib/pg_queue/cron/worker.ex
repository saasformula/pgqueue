defmodule PgQueue.Cron.Worker do
  @moduledoc """
  The builtin job every `PgQueue.Cron` scheduler enqueues for a due entry.
  It runs the entry's worker — its `perform/1`, inline, in this job — once
  per entry and minute, whatever the number of nodes that enqueued it.

  Its args name the entry (`"name"`), its worker, its args and the minute
  (`"tick"`). Before running, the job claims the minute in the `cron_logs`
  table (one row per entry name): the claim succeeds when the row's
  `fired_at` is behind the minute, or is that minute and was claimed by this
  same job (`claimed_by`: queue + message id), so a retry of the winning job
  runs again while the other nodes' copies of it return `:ok` without
  running. The claim commits before the entry runs; the entry's result is
  this job's result, so retries, snoozes and discards follow it.

  `cron_logs` is created on first use (under an advisory lock, so nodes
  starting together don't race), so it needs no migration.
  """
  use PgQueue.Worker, queue: :default

  alias PgQueue.Config
  alias PgQueue.Job

  @table "cron_logs"

  @doc "The table's name."
  @spec table() :: String.t()
  def table, do: @table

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
  # nodes' jobs for the same minute: the first moves the row forward, the
  # others, once it commits, find it taken by another claimant.
  defp claim?(repo, name, tick, claimant) do
    ensure_table!(repo)

    %{num_rows: rows} =
      repo.query!(
        """
        INSERT INTO #{@table} AS log (name, fired_at, claimed_by) VALUES ($1, $2, $3)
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

  @doc false
  # Creates `cron_logs` when it is missing.
  @spec ensure_table!(module()) :: :ok
  def ensure_table!(repo) do
    %{rows: [[exists?]]} = repo.query!("SELECT to_regclass($1) IS NOT NULL", [@table])

    unless exists? do
      {:ok, _} =
        repo.transaction(fn ->
          repo.query!("SELECT pg_advisory_xact_lock(hashtext($1))", [@table])

          repo.query!(
            "CREATE TABLE IF NOT EXISTS #{@table} " <>
              "(name text PRIMARY KEY, fired_at timestamptz NOT NULL, claimed_by text NOT NULL)"
          )
        end)
    end

    :ok
  end
end

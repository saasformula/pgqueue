defmodule PgQueue.Pruner do
  @moduledoc """
  Periodically deletes archived jobs older than `:max_age` seconds, mirroring
  `Oban.Plugins.Pruner`, plus fully-settled `PgQueue.Workflow` graphs of the
  same age. Live (in-flight) jobs and workflows with any pending job are
  untouched — the pruner only trims each queue's `pgmq.a_<name>` archive, the
  settled rows in `pgqueue.workflows`, and expired workflow cache entries, so
  terminal history does not grow without bound.

  (Oban's `Lifeline` plugin has no explicit counterpart: a job whose runner dies
  mid-flight is rescued automatically once its pgmq visibility timeout elapses.)
  """

  use GenServer

  require Logger

  alias PgQueue.Pgmq

  def start_link(opts) do
    GenServer.start_link(__MODULE__, opts, name: __MODULE__)
  end

  @impl true
  def init(opts) do
    state = %{
      queues: Keyword.get(opts, :queues, []),
      max_age: Keyword.get(opts, :max_age, 60 * 60 * 24 * 7),
      interval: Keyword.get(opts, :interval, 60 * 60 * 1_000)
    }

    schedule(state.interval)
    {:ok, state}
  end

  @impl true
  def handle_info(:prune, state) do
    pruned =
      Enum.reduce(state.queues, 0, fn queue, acc ->
        acc + Pgmq.prune_archive(queue, state.max_age)
      end)

    pruned_workflows = prune_workflows(state.max_age)
    prune_cache()

    if pruned > 0 or pruned_workflows > 0 do
      Logger.debug(
        "PgQueue.Pruner: pruned #{pruned} archived jobs, #{pruned_workflows} settled workflows"
      )
    end

    schedule(state.interval)
    {:noreply, state}
  end

  def handle_info(_msg, state), do: {:noreply, state}

  # A workflow is prunable once nothing about it can change — no pending job —
  # and its last activity (insertion / final settle) is older than max_age.
  # Deleting the workflow row cascades to its job rows. Hosts that never
  # installed the workflow tables just skip this.
  defp prune_workflows(max_age) do
    sql = """
    DELETE FROM pgqueue.workflows w
    WHERE w.inserted_at < clock_timestamp() - make_interval(secs => $1)
      AND NOT EXISTS (
        SELECT 1 FROM pgqueue.workflow_jobs j
        WHERE j.workflow_id = w.id
          AND (j.state = 'pending'
               OR j.settled_at >= clock_timestamp() - make_interval(secs => $1))
      )
    """

    case repo().query(sql, [max_age * 1.0]) do
      {:ok, %{num_rows: num_rows}} ->
        num_rows

      {:error, %Postgrex.Error{postgres: %{code: :undefined_table}}} ->
        0

      {:error, error} ->
        Logger.warning("PgQueue.Pruner: workflow prune failed: #{inspect(error)}")
        0
    end
  end

  # Expired workflow cache entries (PgQueue.Workflow "Caching") are dead
  # weight: a lookup already ignores them.
  defp prune_cache do
    case repo().query("DELETE FROM pgqueue.workflow_cache WHERE expires_at < now()", []) do
      {:ok, %{num_rows: num_rows}} -> num_rows
      {:error, %Postgrex.Error{postgres: %{code: :undefined_table}}} -> 0
      {:error, error} -> Logger.warning("PgQueue.Pruner: cache prune failed: #{inspect(error)}")
    end
  end

  defp repo do
    :pgqueue
    |> Application.get_env(PgQueue, [])
    |> Keyword.fetch!(:repo)
  end

  defp schedule(interval), do: Process.send_after(self(), :prune, interval)
end

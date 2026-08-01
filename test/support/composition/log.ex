defmodule PgQueue.CompositionTest.Log do
  @moduledoc """
  A tiny ETS-backed execution log shared by the `PgQueue.Workflow` /
  `PgQueue.Chain` test workers.

  Because `PgQueue.drain_queue/2` executes jobs synchronously, appending each
  worker's label to a public ETS table gives a deterministic record of the order
  in which `process/1` actually ran — the source of truth for asserting
  workflow/chain sequencing.
  """

  @table :pg_queue_composition_test_log

  @doc "Create (or reset) the shared log. Call from a test `setup` block."
  @spec setup() :: :ok
  def setup do
    case :ets.whereis(@table) do
      :undefined -> :ets.new(@table, [:named_table, :public, :ordered_set])
      _tid -> :ets.delete_all_objects(@table)
    end

    :ok
  end

  @doc "Record that `label` executed within the run identified by `run_id`."
  @spec append(term(), term()) :: :ok
  def append(run_id, label) do
    seq = :ets.update_counter(@table, :seq, {2, 1}, {:seq, 0})
    :ets.insert(@table, {{:event, run_id, seq}, label})

    :ok
  end

  @doc "The labels executed for `run_id`, in execution order."
  @spec events(term()) :: [term()]
  def events(run_id) do
    @table
    |> :ets.tab2list()
    |> Enum.flat_map(fn
      {{:event, ^run_id, seq}, label} -> [{seq, label}]
      _other -> []
    end)
    |> Enum.sort()
    |> Enum.map(&elem(&1, 1))
  end
end

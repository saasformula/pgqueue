defmodule PgQueue.CompositionTest.StateReducers do
  @moduledoc false

  # A custom reducer: keeps the largest value written.
  def max(nil, update), do: update
  def max(current, update), do: Kernel.max(current, update)
end

defmodule PgQueue.CompositionTest.RawResultWorker do
  @moduledoc false
  use PgQueue.Workflow, queue: :composition_test

  # Returns a result built in Elixir, for the shapes args cannot express
  # (`overwrite/1` markers, malformed directives).
  @impl PgQueue.Workflow
  def process(%PgQueue.Job{args: args}) do
    PgQueue.CompositionTest.Log.append(args["run_id"], args["label"])

    case args["result"] do
      "overwrite_tags" -> {:ok, nil, update: %{tags: PgQueue.Workflow.overwrite([])}}
      "unknown_directive" -> {:ok, nil, bogus: true}
      "non_list_directives" -> {:ok, nil, %{update: %{}}}
      "tuple_in_update" -> {:ok, nil, update: %{tags: {:not, :json}}}
    end
  end
end

defmodule PgQueue.WorkflowStateTest do
  @moduledoc """
  Covers the shared workflow state (LangGraph's `StateGraph` state): seeding,
  per-key reducers, the `:update` directive, `get_state/1` / `update_state/2`,
  `overwrite/1`, and the guarantees around when a write lands — only on the
  completion that wins the settle, atomically with it.
  """
  use PgQueue.QueueCase, async: false

  import PgQueue.Testing, only: [with_testing_mode: 2]

  alias PgQueue.CompositionTest.{Log, RawResultWorker, StateReducers, WorkflowWorker}

  # The failure-path tests crash jobs on purpose; keep their logs out of the run.
  @moduletag :capture_log
  alias PgQueue.Pgmq
  alias PgQueue.Workflow

  @queue :composition_test

  setup do
    Pgmq.create(@queue)
    Log.setup()
    {:ok, run_id: System.unique_integer([:positive])}
  end

  test "seeds the initial state, JSON-normalized" do
    manual(fn ->
      workflow =
        Workflow.new(state: %{count: 1, tags: [:a]})
        |> Workflow.add(:a, WorkflowWorker.new(%{}))

      Workflow.insert(workflow)

      assert Workflow.get_state(workflow) == %{"count" => 1, "tags" => ["a"]}
    end)
  end

  test "folds every job's update in with its key's reducer", %{run_id: run_id} do
    manual(fn ->
      workflow =
        Workflow.new(
          state: %{"tags" => ["seed"]},
          reducers: [tags: :append, count: :sum, meta: :merge]
        )
        |> Workflow.add(
          :a,
          worker(run_id, "a", %{tags: ["a"], count: 1, meta: %{a: 1}, last: "a"})
        )
        |> Workflow.add(:b, worker(run_id, "b", %{tags: "b", count: 2, meta: %{b: 2}}),
          deps: [:a]
        )
        |> Workflow.add(:c, worker(run_id, "c", %{tags: ["c"], count: 3, meta: %{a: 9}}),
          deps: [:a]
        )
        |> Workflow.add(:d, worker(run_id, "d", %{count: 4, last: "d"}), deps: [:b, :c])

      Workflow.insert(workflow)
      PgQueue.drain_queue(@queue)

      state = Workflow.get_state(workflow)

      # :append keeps every branch's write (a non-list is one element), in
      # completion order after the seed.
      assert hd(state["tags"]) == "seed"
      assert Enum.sort(state["tags"]) == ["a", "b", "c", "seed"]
      assert Enum.take(state["tags"], 2) == ["seed", "a"]
      assert state["count"] == 10
      # :merge — the later write wins per key.
      assert state["meta"]["b"] == 2
      assert state["meta"]["a"] in [1, 9]
      # No reducer: :replace, last writer wins.
      assert state["last"] == "d"
    end)
  end

  test "a job reads the state its upstream wrote", %{run_id: run_id} do
    manual(fn ->
      jobs =
        Workflow.new()
        |> Workflow.add(:a, worker(run_id, "a", %{x: 1}))
        |> Workflow.add(:b, WorkflowWorker.new(args(run_id, "b", %{"read_state" => true})),
          deps: [:a]
        )
        |> Workflow.insert()

      PgQueue.drain_queue(@queue)

      assert Workflow.get_recorded(hd(jobs), :b)["state"] == %{"x" => 1}
    end)
  end

  test "custom reducers, as a capture or {Mod, :fun}", %{run_id: run_id} do
    manual(fn ->
      workflow =
        Workflow.new(reducers: [best: &StateReducers.max/2, also: {StateReducers, :max}])
        |> Workflow.add(:a, worker(run_id, "a", %{best: 3, also: 30}))
        |> Workflow.add(:b, worker(run_id, "b", %{best: 7, also: 10}), deps: [:a])
        |> Workflow.add(:c, worker(run_id, "c", %{best: 5, also: 20}), deps: [:b])

      Workflow.insert(workflow)
      PgQueue.drain_queue(@queue)

      assert Workflow.get_state(workflow) == %{"best" => 7, "also" => 30}
    end)
  end

  test "overwrite/1 bypasses the key's reducer", %{run_id: run_id} do
    manual(fn ->
      workflow =
        Workflow.new(state: %{tags: ["old"]}, reducers: [tags: :append])
        |> Workflow.add(:reset, RawResultWorker.new(raw(run_id, "reset", "overwrite_tags")))
        |> Workflow.add(:b, worker(run_id, "b", %{tags: ["new"]}), deps: [:reset])

      Workflow.insert(workflow)
      PgQueue.drain_queue(@queue)

      assert Workflow.get_state(workflow) == %{"tags" => ["new"]}
    end)
  end

  test "update_state/2 writes from outside through the reducers" do
    manual(fn ->
      workflow =
        Workflow.new(state: %{tags: ["a"], count: 1}, reducers: [tags: :append, count: :sum])
        |> Workflow.add(:a, WorkflowWorker.new(%{}))

      [job] = Workflow.insert(workflow)

      assert {:ok, %{"tags" => ["a", "ext"], "count" => 3}} =
               Workflow.update_state(workflow, %{tags: "ext", count: 2})

      # Any member job or the bare id resolves the same workflow.
      assert {:ok, %{"tags" => []}} =
               Workflow.update_state(job, %{tags: Workflow.overwrite([])})

      assert Workflow.get_state(job.meta["workflow_id"]) == %{"tags" => [], "count" => 3}

      assert Workflow.update_state("wf-missing-#{System.unique_integer()}", %{a: 1}) ==
               {:error, :not_found}

      assert Workflow.get_state("wf-missing-#{System.unique_integer()}") == nil
    end)
  end

  test "a redelivered duplicate of a completed job does not write twice", %{run_id: run_id} do
    manual(fn ->
      [job] =
        Workflow.new(reducers: [count: :sum])
        |> Workflow.add(:only, worker(run_id, "only", %{count: 1}))
        |> Workflow.insert()

      PgQueue.drain_queue(@queue)

      # Same coordinates, new message — as after a crash between the settle
      # and the archive.
      {:ok, _dup} =
        run_id
        |> args("only", %{"update" => %{"count" => 1}})
        |> WorkflowWorker.new(meta: Map.take(job.meta, ["workflow_id", "name"]))
        |> PgQueue.insert()

      PgQueue.drain_queue(@queue)

      assert Workflow.get_state(job) == %{"count" => 1}
      assert Log.events(run_id) == ["only"]
    end)
  end

  test "a reducer that raises fails the job, writes nothing and still settles the graph",
       %{run_id: run_id} do
    manual(fn ->
      workflow =
        Workflow.new(state: %{count: 1}, reducers: [count: :sum])
        |> Workflow.add(
          :bad,
          WorkflowWorker.new(args(run_id, "bad", %{"update" => %{"count" => "NaN"}}),
            max_attempts: 1
          )
        )
        |> Workflow.add(:dep, worker(run_id, "dep", %{count: 1}), deps: [:bad])

      jobs = Workflow.insert(workflow)
      PgQueue.drain_queue(@queue)

      # The settle rolled back (no state write), and on the final attempt the
      # job settled discarded so its dependent did not wait forever.
      assert Workflow.get_state(workflow) == %{"count" => 1}

      assert %{state: :failed, nodes: %{"bad" => :discarded, "dep" => :cancelled}} =
               Workflow.status(workflow)

      assert view(jobs, "bad").error["reason"] =~ "settle_failed"
      assert Log.events(run_id) == ["bad"]
    end)
  end

  test "a malformed directive fails the attempt like a crash", %{run_id: run_id} do
    manual(fn ->
      for result <- ["unknown_directive", "non_list_directives", "tuple_in_update"] do
        workflow =
          Workflow.new()
          |> Workflow.add(:a, RawResultWorker.new(raw(run_id, result, result), max_attempts: 1))

        Workflow.insert(workflow)
        PgQueue.drain_queue(@queue)

        assert %{nodes: %{"a" => :discarded}} = Workflow.status(workflow), result
      end
    end)
  end

  test "new/1 rejects reducers that cannot be persisted" do
    assert_raise ArgumentError, ~r/anonymous function/, fn ->
      Workflow.new(reducers: [tags: fn a, b -> a ++ b end])
    end

    assert_raise ArgumentError, ~r/unknown reducer/, fn ->
      Workflow.new(reducers: [tags: :concat])
    end

    assert_raise ArgumentError, ~r/not an exported function/, fn ->
      Workflow.new(reducers: [tags: {StateReducers, :missing}])
    end
  end

  test "a sub-workflow's state and reducers merge into the parent's", %{run_id: run_id} do
    manual(fn ->
      inner =
        Workflow.new(state: %{inner: 1, shared: "inner"}, reducers: [xs: :append])
        |> Workflow.add(:x, worker(run_id, "x", %{xs: ["x"]}))

      workflow =
        Workflow.new(state: %{outer: 2, shared: "outer"})
        |> Workflow.add_workflow(:sub, inner)
        |> Workflow.add(:y, worker(run_id, "y", %{xs: ["y"]}), deps: [:sub])

      Workflow.insert(workflow)
      PgQueue.drain_queue(@queue)

      assert Workflow.get_state(workflow) == %{
               "inner" => 1,
               "outer" => 2,
               "shared" => "outer",
               "xs" => ["x", "y"]
             }
    end)
  end

  test "directives are dropped when a workflow worker runs outside a workflow", %{
    run_id: run_id
  } do
    manual(fn ->
      {:ok, job} = PgQueue.insert(worker(run_id, "solo", %{count: 1}))

      assert %{completed: 1} = PgQueue.drain_queue(@queue)
      assert %{status: "completed"} = Enum.find(Pgmq.archived(@queue), &(&1.msg_id == job.id))
    end)
  end

  # --- helpers ------------------------------------------------------------

  defp args(run_id, label, extra), do: Map.merge(%{"run_id" => run_id, "label" => label}, extra)

  defp worker(run_id, label, update) do
    WorkflowWorker.new(args(run_id, label, %{"update" => update}))
  end

  defp raw(run_id, label, result), do: args(run_id, label, %{"result" => result})

  defp manual(fun), do: with_testing_mode(:manual, fun)

  defp view(jobs, name) do
    jobs
    |> hd()
    |> Workflow.all_jobs()
    |> Enum.find(&(&1.name == name))
  end
end

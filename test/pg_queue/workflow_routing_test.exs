defmodule PgQueue.CompositionTest.Routes do
  @moduledoc false

  # Routers for the routing tests: called as router(value, state).
  def by_value(%{"value" => target}, _state), do: target
  def by_state(_value, state), do: state["next"]
end

defmodule PgQueue.WorkflowRoutingTest do
  @moduledoc """
  Covers routing — LangGraph's conditional edges: the `:goto` directive and
  build-time routers, the `skipped` state and how skips flow through joins,
  name resolution inside sub-workflows, and `retry_failed/2` honoring routing
  decisions already made.
  """
  use PgQueue.QueueCase, async: false

  import PgQueue.Testing, only: [with_testing_mode: 2]

  alias PgQueue.CompositionTest.{Log, Routes, WorkflowWorker}
  alias PgQueue.Pgmq
  alias PgQueue.Workflow

  # The failure-path tests crash jobs on purpose; keep their logs out of the run.
  @moduletag :capture_log

  @queue :composition_test

  setup do
    Pgmq.create(@queue)
    Log.setup()
    {:ok, run_id: System.unique_integer([:positive])}
  end

  test "goto releases the chosen dependent and skips the others", %{run_id: run_id} do
    manual(fn ->
      workflow =
        Workflow.new()
        |> Workflow.add(:classify, job(run_id, "classify", %{"goto" => "reply"}))
        |> Workflow.add(:quarantine, job(run_id, "quarantine"), deps: [:classify])
        |> Workflow.add(:reply, job(run_id, "reply"), deps: [:classify])
        |> Workflow.add(:audit, job(run_id, "audit"), deps: [:quarantine, :reply])

      jobs = Workflow.insert(workflow)
      PgQueue.drain_queue(@queue)

      # The join ran: one of its paths was taken.
      assert Log.events(run_id) == ["classify", "reply", "audit"]

      assert %{
               state: :completed,
               nodes: %{
                 "classify" => :completed,
                 "quarantine" => :skipped,
                 "reply" => :completed,
                 "audit" => :completed
               }
             } = Workflow.status(workflow)

      assert view(jobs, "classify").routes == ["reply"]
      assert view(jobs, "reply").routes == nil

      # The skipped job's suspended message went to the archive, not a claim.
      assert Pgmq.list(@queue) == []
      skipped_id = job_named(jobs, "quarantine").id
      archived = Enum.find(Pgmq.archived(@queue), &(&1.msg_id == skipped_id))
      assert archived.meta["reason"] =~ "skipped"
    end)
  end

  test "goto [] releases nothing, and the skip flows through joins", %{run_id: run_id} do
    manual(fn ->
      workflow =
        Workflow.new()
        |> Workflow.add(:a, job(run_id, "a", %{"goto" => []}))
        |> Workflow.add(:x, job(run_id, "x"), deps: [:a])
        |> Workflow.add(:y, job(run_id, "y"), deps: [:a])
        |> Workflow.add(:join, job(run_id, "join"), deps: [:x, :y])
        |> Workflow.add(:tail, job(run_id, "tail"), deps: [:join])

      Workflow.insert(workflow)
      PgQueue.drain_queue(@queue)

      assert Log.events(run_id) == ["a"]

      assert %{state: :completed, counts: %{completed: 1, skipped: 4}} =
               Workflow.status(workflow)

      assert Pgmq.list(@queue) == []
    end)
  end

  test "a job that waits on a still-running path is not skipped early", %{run_id: run_id} do
    manual(fn ->
      # join waits on a skipped branch (b) and a live one (c → d).
      workflow =
        Workflow.new()
        |> Workflow.add(:a, job(run_id, "a", %{"goto" => "c"}))
        |> Workflow.add(:b, job(run_id, "b"), deps: [:a])
        |> Workflow.add(:c, job(run_id, "c"), deps: [:a])
        |> Workflow.add(:d, job(run_id, "d"), deps: [:c])
        |> Workflow.add(:join, job(run_id, "join"), deps: [:b, :d])

      Workflow.insert(workflow)
      PgQueue.drain_queue(@queue)

      assert Log.events(run_id) == ["a", "c", "d", "join"]
      assert %{nodes: %{"b" => :skipped, "join" => :completed}} = Workflow.status(workflow)
    end)
  end

  test "a router declared on the graph decides from the recorded value", %{run_id: run_id} do
    manual(fn ->
      workflow =
        Workflow.new()
        |> Workflow.add(:pick, job(run_id, "pick", %{"value" => "right"}),
          route: &Routes.by_value/2
        )
        |> Workflow.add(:left, job(run_id, "left"), deps: [:pick])
        |> Workflow.add(:right, job(run_id, "right"), deps: [:pick])

      Workflow.insert(workflow)
      PgQueue.drain_queue(@queue)

      assert Log.events(run_id) == ["pick", "right"]
      assert %{nodes: %{"left" => :skipped}} = Workflow.status(workflow)
    end)
  end

  test "a router sees the state after the job's own update", %{run_id: run_id} do
    manual(fn ->
      workflow =
        Workflow.new(state: %{next: "left"})
        |> Workflow.add(:pick, job(run_id, "pick", %{"update" => %{"next" => "right"}}),
          route: {Routes, :by_state}
        )
        |> Workflow.add(:left, job(run_id, "left"), deps: [:pick])
        |> Workflow.add(:right, job(run_id, "right"), deps: [:pick])

      Workflow.insert(workflow)
      PgQueue.drain_queue(@queue)

      assert Log.events(run_id) == ["pick", "right"]
    end)
  end

  test "an explicit goto overrides the router", %{run_id: run_id} do
    manual(fn ->
      workflow =
        Workflow.new()
        |> Workflow.add(:pick, job(run_id, "pick", %{"value" => "right", "goto" => "left"}),
          route: &Routes.by_value/2
        )
        |> Workflow.add(:left, job(run_id, "left"), deps: [:pick])
        |> Workflow.add(:right, job(run_id, "right"), deps: [:pick])

      Workflow.insert(workflow)
      PgQueue.drain_queue(@queue)

      assert Log.events(run_id) == ["pick", "left"]
    end)
  end

  test "names resolve inside the routing job's sub-workflow first", %{run_id: run_id} do
    manual(fn ->
      # The nested worker routes with its local name ("left"), not "sub/left".
      inner =
        Workflow.new()
        |> Workflow.add(:decide, job(run_id, "decide", %{"goto" => "left"}))
        |> Workflow.add(:left, job(run_id, "left"), deps: [:decide])
        |> Workflow.add(:right, job(run_id, "right"), deps: [:decide])

      workflow =
        Workflow.new()
        |> Workflow.add_workflow(:sub, inner)
        |> Workflow.add(:after, job(run_id, "after"), deps: [:sub])

      Workflow.insert(workflow)
      PgQueue.drain_queue(@queue)

      assert Log.events(run_id) == ["decide", "left", "after"]
      assert %{nodes: %{"sub/right" => :skipped}} = Workflow.status(workflow)
    end)
  end

  test "routing to a sub-workflow's name releases its entry jobs", %{run_id: run_id} do
    manual(fn ->
      branch =
        Workflow.new()
        |> Workflow.add(:fetch, job(run_id, "fetch"))
        |> Workflow.add(:parse, job(run_id, "parse"), deps: [:fetch])

      workflow =
        Workflow.new()
        |> Workflow.add(:top, job(run_id, "top", %{"goto" => "ingest"}))
        |> Workflow.add_workflow(:ingest, branch, deps: [:top])
        |> Workflow.add(:other, job(run_id, "other"), deps: [:top])

      Workflow.insert(workflow)
      PgQueue.drain_queue(@queue)

      assert Log.events(run_id) == ["top", "fetch", "parse"]
      assert %{nodes: %{"other" => :skipped}} = Workflow.status(workflow)
    end)
  end

  test "routing to a job that is not a dependent fails the attempt", %{run_id: run_id} do
    manual(fn ->
      workflow =
        Workflow.new()
        |> Workflow.add(:a, job(run_id, "a", %{"goto" => "nowhere"}, max_attempts: 1))
        |> Workflow.add(:b, job(run_id, "b"), deps: [:a])

      jobs = Workflow.insert(workflow)
      PgQueue.drain_queue(@queue)

      assert %{state: :failed, nodes: %{"a" => :discarded, "b" => :cancelled}} =
               Workflow.status(workflow)

      assert view(jobs, "a").error["reason"] =~ "not one of its dependents"
    end)
  end

  test "a malformed goto fails the attempt", %{run_id: run_id} do
    manual(fn ->
      workflow =
        Workflow.new()
        |> Workflow.add(:a, job(run_id, "a", %{"goto" => 42}, max_attempts: 1))

      Workflow.insert(workflow)
      PgQueue.drain_queue(@queue)

      assert %{nodes: %{"a" => :discarded}} = Workflow.status(workflow)
    end)
  end

  test "retry_failed/2 honors the routing decisions already made", %{run_id: run_id} do
    manual(fn ->
      # a routes to b only; c is skipped. b fails, cascading into join.
      workflow =
        Workflow.new()
        |> Workflow.add(:a, job(run_id, "a", %{"goto" => "b"}))
        |> Workflow.add(:b, job(run_id, "b", %{"outcome" => "fail_first"}, max_attempts: 1),
          deps: [:a]
        )
        |> Workflow.add(:c, job(run_id, "c"), deps: [:a])
        |> Workflow.add(:join, job(run_id, "join"), deps: [:b, :c])

      Workflow.insert(workflow)
      PgQueue.drain_queue(@queue)

      assert %{nodes: %{"b" => :discarded, "c" => :skipped, "join" => :cancelled}} =
               Workflow.status(workflow)

      # b and the join it took down are retried; c stays skipped and a's
      # routing is not revisited.
      assert Workflow.retry_failed(workflow) == 2
      PgQueue.drain_queue(@queue)

      assert Log.events(run_id) == ["a", "b", "b", "join"]

      assert %{state: :completed, nodes: %{"c" => :skipped, "join" => :completed}} =
               Workflow.status(workflow)
    end)
  end

  test "add/4 rejects a router that cannot be persisted" do
    assert_raise ArgumentError, ~r/anonymous function/, fn ->
      Workflow.add(Workflow.new(), :a, WorkflowWorker.new(%{}), route: fn _v, _s -> [] end)
    end

    assert_raise ArgumentError, ~r/not an exported function/, fn ->
      Workflow.add(Workflow.new(), :a, WorkflowWorker.new(%{}), route: {Routes, :missing})
    end
  end

  # --- helpers ------------------------------------------------------------

  defp job(run_id, label, extra \\ %{}, opts \\ []) do
    WorkflowWorker.new(Map.merge(%{"run_id" => run_id, "label" => label}, extra), opts)
  end

  defp manual(fun), do: with_testing_mode(:manual, fun)

  defp job_named(jobs, name), do: Enum.find(jobs, &(&1.meta["name"] == name))

  defp view(jobs, name) do
    jobs
    |> hd()
    |> Workflow.all_jobs()
    |> Enum.find(&(&1.name == name))
  end
end

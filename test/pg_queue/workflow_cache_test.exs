defmodule PgQueue.CompositionTest.CachedWorker do
  @moduledoc false
  use PgQueue.Workflow, queue: :composition_test, cache: [ttl: 3600]

  alias PgQueue.CompositionTest.Log

  # Logs each real run (a cache hit leaves no log line), records an echo of
  # args "value", appends its label to "seen", and routes per args "goto".
  @impl PgQueue.Workflow
  def process(%PgQueue.Job{args: args}) do
    Log.append(args["run_id"], args["label"])

    case args["outcome"] do
      "error" ->
        {:error, :boom}

      _ok ->
        route = if args["goto"], do: [goto: args["goto"]], else: []
        {:ok, %{"echo" => args["value"]}, [update: %{"seen" => [args["label"]]}] ++ route}
    end
  end
end

defmodule PgQueue.CompositionTest.KeyedCacheWorker do
  @moduledoc false
  use PgQueue.Workflow, queue: :composition_test, cache: true

  @impl PgQueue.Workflow
  def cache_key(%PgQueue.Job{args: args}), do: args["key"]

  @impl PgQueue.Workflow
  def process(%PgQueue.Job{args: args}) do
    PgQueue.CompositionTest.Log.append(args["run_id"], args["label"])
    {:ok, args["label"]}
  end
end

defmodule PgQueue.WorkflowCacheTest do
  @moduledoc """
  Covers node caching — LangGraph's `CachePolicy`: a job with a cache policy
  reuses the result (value, state writes, routing) of an earlier run with the
  same input instead of running, within its ttl; the key defaults to args plus
  the shared state, or `cache_key/1`; per-job overrides; and what is never
  cached.
  """
  use PgQueue.QueueCase, async: false

  import PgQueue.Testing, only: [with_testing_mode: 2]

  alias PgQueue.CompositionTest.{AskWorker, CachedWorker, KeyedCacheWorker, Log, WorkflowWorker}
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

  test "a later run with the same input reuses the cached result", %{run_id: run_id} do
    manual(fn ->
      run = fn -> run(Workflow.new(reducers: [seen: :append]), :c, cached(run_id, "c")) end

      first = run.()
      second = run.()

      # process/1 ran once; the second workflow completed from the cache, with
      # the recorded value and state write of the first.
      assert Log.events(run_id) == ["c"]
      assert %{state: :completed} = Workflow.status(second)
      assert Workflow.get_recorded(job_of(second), :c) == %{"echo" => "v"}
      assert Workflow.get_state(second) == %{"seen" => ["c"]}

      assert [%{source: :job, name: "c"} | _] = Workflow.history(first)

      assert [%{source: :cache, name: "c", writes: %{"seen" => ["c"]}} | _] =
               Workflow.history(second)
    end)
  end

  test "another input — args or state — misses", %{run_id: run_id} do
    manual(fn ->
      run(Workflow.new(), :c, cached(run_id, "c"))
      run(Workflow.new(), :c, cached(run_id, "c", %{"value" => "other"}))
      run(Workflow.new(state: %{tenant: 2}), :c, cached(run_id, "c"))

      assert Log.events(run_id) == ["c", "c", "c"]
    end)
  end

  test "an expired entry misses", %{run_id: run_id} do
    manual(fn ->
      run(Workflow.new(), :c, cached(run_id, "c"))

      TestRepo.query!(
        "UPDATE pgqueue.workflow_cache SET expires_at = now() - interval '1 second'"
      )

      run(Workflow.new(), :c, cached(run_id, "c"))

      assert Log.events(run_id) == ["c", "c"]
    end)
  end

  test "a cache hit replays the routing decision", %{run_id: run_id} do
    manual(fn ->
      build = fn ->
        Workflow.new()
        |> Workflow.add(:pick, cached(run_id, "pick", %{"goto" => "left"}))
        |> Workflow.add(:left, runner(run_id, "left"), deps: [:pick])
        |> Workflow.add(:right, runner(run_id, "right"), deps: [:pick])
      end

      Workflow.insert(build.())
      PgQueue.drain_queue(@queue)
      second = build.()
      Workflow.insert(second)
      PgQueue.drain_queue(@queue)

      assert Log.events(run_id) == ["pick", "left", "left"]
      assert %{nodes: %{"right" => :skipped}} = Workflow.status(second)
    end)
  end

  test "add/4's :cache opts a job in or out", %{run_id: run_id} do
    manual(fn ->
      # A worker without a policy, cached for this node only...
      run(Workflow.new(), :w, runner(run_id, "w"), cache: [ttl: 60])
      run(Workflow.new(), :w, runner(run_id, "w"), cache: [ttl: 60])
      # ...and a cached worker opted out.
      run(Workflow.new(), :c, cached(run_id, "c"), cache: false)
      run(Workflow.new(), :c, cached(run_id, "c"), cache: false)

      assert Log.events(run_id) == ["w", "c", "c"]
    end)
  end

  test "cache_key/1 decides what counts as the same input", %{run_id: run_id} do
    manual(fn ->
      first = KeyedCacheWorker.new(%{"run_id" => run_id, "label" => "first", "key" => "k"})
      second = KeyedCacheWorker.new(%{"run_id" => run_id, "label" => "second", "key" => "k"})

      run(Workflow.new(), :k, first)
      workflow = run(Workflow.new(), :k, second)

      assert Log.events(run_id) == ["first"]
      assert Workflow.get_recorded(job_of(workflow), :k) == "first"
    end)
  end

  test "failures, sends and resumed runs are not cached", %{run_id: run_id} do
    manual(fn ->
      run(
        Workflow.new(),
        :bad,
        CachedWorker.new(args(run_id, "bad", %{"outcome" => "error"}), max_attempts: 1)
      )

      run(Workflow.new(), :sender, runner(run_id, "sender", %{"send" => [%{"label" => "kid"}]}),
        cache: true
      )

      asked =
        Workflow.add(Workflow.new(), :ask, AskWorker.new(args(run_id, "ask", %{"ask" => ["?"]})),
          cache: true
        )

      Workflow.insert(asked)
      PgQueue.drain_queue(@queue)
      :ok = Workflow.resume(asked, %{ask: "yes"})
      PgQueue.drain_queue(@queue)

      assert %{state: :completed} = Workflow.status(asked)
      assert cache_entries() == 0
    end)
  end

  test "clear_cache/1 drops entries, all or one worker's", %{run_id: run_id} do
    manual(fn ->
      run(Workflow.new(), :c, cached(run_id, "c"))
      run(Workflow.new(), :k, KeyedCacheWorker.new(args(run_id, "k", %{"key" => 1})))
      assert cache_entries() == 2

      assert Workflow.clear_cache(KeyedCacheWorker) == 1
      assert Workflow.clear_cache() == 1
      assert cache_entries() == 0
    end)
  end

  test "an invalid cache option is rejected" do
    assert_raise ArgumentError, ~r/ttl must be a positive integer/, fn ->
      Workflow.add(Workflow.new(), :a, WorkflowWorker.new(%{}), cache: [ttl: 0])
    end

    assert_raise ArgumentError, ~r/invalid cache option/, fn ->
      Workflow.add(Workflow.new(), :a, WorkflowWorker.new(%{}), cache: :forever)
    end
  end

  # --- helpers ------------------------------------------------------------

  # Inserts `workflow` with one job and drains it; returns the workflow.
  defp run(workflow, name, job, opts \\ []) do
    workflow = Workflow.add(workflow, name, job, opts)
    Workflow.insert(workflow)
    PgQueue.drain_queue(@queue)
    workflow
  end

  defp args(run_id, label, extra), do: Map.merge(%{"run_id" => run_id, "label" => label}, extra)

  defp cached(run_id, label, extra \\ %{}) do
    CachedWorker.new(args(run_id, label, Map.merge(%{"value" => "v"}, extra)))
  end

  defp runner(run_id, label, extra \\ %{}), do: WorkflowWorker.new(args(run_id, label, extra))

  defp job_of(%Workflow{id: id}),
    do: %PgQueue.Job{
      queue: @queue,
      worker: nil,
      args: %{},
      max_attempts: 1,
      meta: %{"workflow_id" => id}
    }

  defp cache_entries do
    %{rows: [[count]]} = TestRepo.query!("SELECT count(*) FROM pgqueue.workflow_cache")
    count
  end

  defp manual(fun), do: with_testing_mode(:manual, fun)
end

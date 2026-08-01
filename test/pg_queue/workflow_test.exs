defmodule PgQueue.CompositionTest.WorkflowWorker do
  @moduledoc false
  use PgQueue.Workflow, queue: :composition_test

  @impl PgQueue.Workflow
  def process(job), do: PgQueue.CompositionTest.Runner.run(job)
end

defmodule PgQueue.CompositionTest.IgnoreWorker do
  @moduledoc false
  use PgQueue.Workflow,
    queue: :composition_test,
    on_cancelled: :ignore,
    on_discarded: :ignore

  @impl PgQueue.Workflow
  def process(job), do: PgQueue.CompositionTest.Runner.run(job)
end

defmodule PgQueue.CompositionTest.OtherQueueWorker do
  @moduledoc false
  use PgQueue.Workflow, queue: :composition_other

  @impl PgQueue.Workflow
  def process(job), do: PgQueue.CompositionTest.Runner.run(job)
end

defmodule PgQueue.WorkflowTest do
  @moduledoc """
  Covers the `PgQueue.Workflow` engine — graph state in `pgqueue.workflow_jobs`,
  suspended insertion, event-driven wakes and cascades — against the real pgmq
  install (via `PgQueue.TestRepo`): the builder/stamping, every topology,
  recorded/cascading outputs, cascade policies, and the workflow-level
  operations.

  Most tests drive the graph with a **plain** `PgQueue.drain_queue/1`: only
  dependency-free jobs are visible at insert, so anything that runs beyond them
  proves the engine woke it (`with_scheduled:` would mask that by waking
  everything).
  """
  use PgQueue.QueueCase, async: false

  import PgQueue.Testing, only: [with_testing_mode: 2]

  alias PgQueue.CompositionTest.{IgnoreWorker, Log, OtherQueueWorker, WorkflowWorker}
  alias PgQueue.Pgmq
  alias PgQueue.Workflow

  @queue :composition_test
  @other_queue :composition_other

  setup do
    # Queues are provisioned by `PgQueue.Initializer` at boot in a host app;
    # this suite has no supervision tree, so create its queues in-transaction.
    Pgmq.create(@queue)
    Pgmq.create(@other_queue)
    Log.setup()
    {:ok, run_id: System.unique_integer([:positive])}
  end

  describe "builder" do
    test "stamps the graph coordinates onto every job's message" do
      metas =
        Workflow.new(id: "wf-1")
        |> Workflow.add(:a, WorkflowWorker.new(%{"label" => "a"}))
        |> Workflow.add(:b, WorkflowWorker.new(%{"label" => "b"}), deps: [:a])
        |> Workflow.jobs()
        |> Enum.map(& &1.meta)

      # Only the coordinates ride in the message; edges/policies live in the
      # workflow tables.
      assert [
               %{"workflow_id" => "wf-1", "name" => "a"},
               %{"workflow_id" => "wf-1", "name" => "b"}
             ] = metas
    end

    test "rejects a duplicate job name" do
      assert_raise ArgumentError, ~r/already has a job/, fn ->
        Workflow.new()
        |> Workflow.add(:a, WorkflowWorker.new(%{}))
        |> Workflow.add(:a, WorkflowWorker.new(%{}))
      end
    end

    test "rejects a dependency that is not in the workflow" do
      workflow =
        Workflow.new()
        |> Workflow.add(:a, WorkflowWorker.new(%{}), deps: [:ghost])

      assert_raise ArgumentError, ~r/not in the workflow/, fn ->
        Workflow.jobs(workflow)
      end
    end

    test "rejects a dependency cycle" do
      workflow =
        Workflow.new()
        |> Workflow.add(:a, WorkflowWorker.new(%{}), deps: [:b])
        |> Workflow.add(:b, WorkflowWorker.new(%{}), deps: [:a])

      assert_raise ArgumentError, ~r/cycle/, fn -> Workflow.jobs(workflow) end
    end

    test "rejects a self-dependency" do
      workflow =
        Workflow.new()
        |> Workflow.add(:a, WorkflowWorker.new(%{}), deps: [:a])

      assert_raise ArgumentError, ~r/cycle/, fn -> Workflow.jobs(workflow) end
    end

    test "expands a sub-workflow dependency to its leaf jobs", %{run_id: run_id} do
      manual(fn ->
        inner =
          Workflow.new()
          |> Workflow.add(:fetch, WorkflowWorker.new(args(run_id, "fetch")))
          |> Workflow.add(:parse, WorkflowWorker.new(args(run_id, "parse")), deps: [:fetch])

        jobs =
          Workflow.new()
          |> Workflow.add(:setup, WorkflowWorker.new(args(run_id, "setup")))
          |> Workflow.add_workflow(:ingest, inner, deps: [:setup])
          |> Workflow.add(:report, WorkflowWorker.new(args(run_id, "report")), deps: [:ingest])
          |> Workflow.insert()

        deps =
          jobs
          |> job_named("setup")
          |> Workflow.all_jobs()
          |> Map.new(fn view -> {view.name, view.deps} end)

        assert deps["ingest/fetch"] == ["setup"]
        assert deps["ingest/parse"] == ["ingest/fetch"]
        assert deps["report"] == ["ingest/parse"]
      end)
    end

    test "carries a nested sub-workflow's own groups along", %{run_id: run_id} do
      manual(fn ->
        # The innermost workflow is nested twice; a job in the middle layer
        # depends on the inner *group*, which must survive the outer nesting.
        innermost =
          Workflow.new()
          |> Workflow.add(:a, WorkflowWorker.new(args(run_id, "a")))

        middle =
          Workflow.new()
          |> Workflow.add_workflow(:inner, innermost)
          |> Workflow.add(:after_inner, WorkflowWorker.new(args(run_id, "after")), deps: [:inner])

        jobs =
          Workflow.new()
          |> Workflow.add_workflow(:outer, middle)
          |> Workflow.insert()

        deps =
          jobs
          |> job_named("outer/inner/a")
          |> Workflow.all_jobs()
          |> Map.new(fn view -> {view.name, view.deps} end)

        assert deps["outer/after_inner"] == ["outer/inner/a"]
      end)
    end

    test "round-trips a static context", %{run_id: run_id} do
      manual(fn ->
        [job] =
          Workflow.new(context: %{"tenant" => 7})
          |> Workflow.add(:a, WorkflowWorker.new(args(run_id, "a")))
          |> Workflow.insert()

        assert Workflow.context(job) == %{"tenant" => 7}
      end)
    end
  end

  describe "execution" do
    test "enqueues dependents suspended — only roots are claimable", %{run_id: run_id} do
      manual(fn ->
        jobs =
          Workflow.new()
          |> Workflow.add(:a, WorkflowWorker.new(args(run_id, "a")))
          |> Workflow.add(:b, WorkflowWorker.new(args(run_id, "b")), deps: [:a])
          |> Workflow.insert()

        a_id = job_named(jobs, "a").id

        assert [%{msg_id: ^a_id}] = Pgmq.read(@queue, 0, 10)

        b_message = queued_message(job_named(jobs, "b").id)
        assert DateTime.compare(b_message.vt, DateTime.utc_now()) == :gt
      end)
    end

    test "a plain drain completes a linear chain — completions wake dependents", %{
      run_id: run_id
    } do
      manual(fn ->
        Workflow.new()
        |> Workflow.add(:a, WorkflowWorker.new(args(run_id, "a")))
        |> Workflow.add(:b, WorkflowWorker.new(args(run_id, "b")), deps: [:a])
        |> Workflow.add(:c, WorkflowWorker.new(args(run_id, "c")), deps: [:b])
        |> Workflow.insert()

        # No with_scheduled: b and c are suspended, so running them proves the
        # engine made them visible as their dependencies settled.
        PgQueue.drain_queue(@queue)

        assert Log.events(run_id) == ["a", "b", "c"]
      end)
    end

    test "fans out then fans back in", %{run_id: run_id} do
      manual(fn ->
        Workflow.new()
        |> Workflow.add(:setup, WorkflowWorker.new(args(run_id, "setup")))
        |> Workflow.add(:x, WorkflowWorker.new(args(run_id, "x")), deps: [:setup])
        |> Workflow.add(:y, WorkflowWorker.new(args(run_id, "y")), deps: [:setup])
        |> Workflow.add(:join, WorkflowWorker.new(args(run_id, "join")), deps: [:x, :y])
        |> Workflow.insert()

        PgQueue.drain_queue(@queue)

        events = Log.events(run_id)
        assert List.first(events) == "setup"
        assert List.last(events) == "join"
        assert Enum.sort(events) == ["join", "setup", "x", "y"]
      end)
    end

    test "cascades recorded output down to dependents", %{run_id: run_id} do
      manual(fn ->
        jobs =
          Workflow.new()
          |> Workflow.add(:a, WorkflowWorker.new(args(run_id, "a", %{"value" => "A"})))
          |> Workflow.add(:b, WorkflowWorker.new(args(run_id, "b")), deps: [:a])
          |> Workflow.add(:c, WorkflowWorker.new(args(run_id, "c")), deps: [:b])
          |> Workflow.insert()

        PgQueue.drain_queue(@queue)

        any_job = job_named(jobs, "a")

        assert Workflow.get_recorded(any_job, "a")["value"] == "A"
        assert Workflow.get_recorded(any_job, "b")["seen"] == ["a"]
        assert Enum.sort(Workflow.get_recorded(any_job, "c")["seen"]) == ["a", "b"]
      end)
    end

    test "settles a dependent cancelled when its dependency is cancelled", %{run_id: run_id} do
      manual(fn ->
        jobs =
          Workflow.new()
          |> Workflow.add(
            :root,
            WorkflowWorker.new(args(run_id, "root", %{"outcome" => "cancel"}))
          )
          |> Workflow.add(:dep, WorkflowWorker.new(args(run_id, "dep")), deps: [:root])
          |> Workflow.insert()

        PgQueue.drain_queue(@queue)

        assert state(jobs, "root") == "cancelled"
        assert state(jobs, "dep") == "cancelled"
        # The cascade also archived the dependent's suspended message.
        assert Pgmq.list(@queue) == []
        assert Log.events(run_id) == ["root"]
      end)
    end

    test "proceeds past a cancelled dependency when on_cancelled: :ignore", %{run_id: run_id} do
      manual(fn ->
        jobs =
          Workflow.new()
          |> Workflow.add(
            :root,
            WorkflowWorker.new(args(run_id, "root", %{"outcome" => "cancel"}))
          )
          |> Workflow.add(:dep, IgnoreWorker.new(args(run_id, "dep")), deps: [:root])
          |> Workflow.insert()

        PgQueue.drain_queue(@queue)

        assert state(jobs, "root") == "cancelled"
        assert state(jobs, "dep") == "completed"
        assert Log.events(run_id) == ["root", "dep"]
      end)
    end

    test "settles a dependent cancelled when its dependency is discarded", %{run_id: run_id} do
      manual(fn ->
        jobs =
          Workflow.new()
          |> Workflow.add(
            :root,
            WorkflowWorker.new(args(run_id, "root", %{"outcome" => "error"}), max_attempts: 1)
          )
          |> Workflow.add(:dep, WorkflowWorker.new(args(run_id, "dep")), deps: [:root])
          |> Workflow.insert()

        PgQueue.drain_queue(@queue)

        assert state(jobs, "root") == "discarded"
        assert state(jobs, "dep") == "cancelled"
        assert %{"upstream" => "root", "upstream_state" => "discarded"} = error(jobs, "dep")
      end)
    end

    test "cancels a message whose workflow state is gone (pruned/orphaned)", %{run_id: run_id} do
      manual(fn ->
        {:ok, job} =
          run_id
          |> args("solo")
          |> WorkflowWorker.new(meta: %{"workflow_id" => "wf-pruned-#{run_id}", "name" => "solo"})
          |> PgQueue.insert()

        PgQueue.drain_queue(@queue)

        archived = Enum.find(Pgmq.archived(@queue), fn row -> row.msg_id == job.id end)
        assert archived.status == "cancelled"
        assert archived.meta["reason"] =~ "missing_workflow"
        assert Log.events(run_id) == []
      end)
    end

    test "does not re-run an already-settled job on message redelivery", %{run_id: run_id} do
      manual(fn ->
        [job] =
          Workflow.new()
          |> Workflow.add(:only, WorkflowWorker.new(args(run_id, "only", %{"value" => "V"})))
          |> Workflow.insert()

        PgQueue.drain_queue(@queue)
        assert Log.events(run_id) == ["only"]

        # Simulate an at-least-once redelivery: same coordinates, new message
        # (as after a crash between the settle and the archive).
        {:ok, _dup} =
          run_id
          |> args("only")
          |> WorkflowWorker.new(meta: Map.take(job.meta, ["workflow_id", "name"]))
          |> PgQueue.insert()

        PgQueue.drain_queue(@queue)

        # The duplicate settled as completed without running process/1 again,
        # and the recorded value is intact.
        assert Log.events(run_id) == ["only"]
        assert Workflow.get_recorded(job, "only")["value"] == "V"
      end)
    end

    test "runs a nested sub-workflow in order", %{run_id: run_id} do
      manual(fn ->
        inner =
          Workflow.new()
          |> Workflow.add(:fetch, WorkflowWorker.new(args(run_id, "fetch")))
          |> Workflow.add(:parse, WorkflowWorker.new(args(run_id, "parse")), deps: [:fetch])

        Workflow.new()
        |> Workflow.add(:setup, WorkflowWorker.new(args(run_id, "setup")))
        |> Workflow.add_workflow(:ingest, inner, deps: [:setup])
        |> Workflow.add(:report, WorkflowWorker.new(args(run_id, "report")), deps: [:ingest])
        |> Workflow.insert()

        PgQueue.drain_queue(@queue)

        assert Log.events(run_id) == ["setup", "fetch", "parse", "report"]
      end)
    end

    test "wakes dependents across queues in a multi-queue workflow", %{run_id: run_id} do
      manual(fn ->
        jobs =
          Workflow.new()
          |> Workflow.add(:first, WorkflowWorker.new(args(run_id, "first")))
          |> Workflow.add(:middle, OtherQueueWorker.new(args(run_id, "middle")), deps: [:first])
          |> Workflow.add(:last, WorkflowWorker.new(args(run_id, "last")), deps: [:middle])
          |> Workflow.insert()

        # Plain drains, alternating queues: each round only picks up what the
        # previous completion woke.
        PgQueue.drain_queue(@queue)
        PgQueue.drain_queue(@other_queue)
        PgQueue.drain_queue(@queue)

        assert Log.events(run_id) == ["first", "middle", "last"]
        assert state(jobs, "first") == "completed"
        assert state(jobs, "middle") == "completed"
        assert state(jobs, "last") == "completed"
      end)
    end

    test "the polling backstop snoozes until the blocking dependency is due", %{run_id: run_id} do
      manual(fn ->
        jobs =
          Workflow.new()
          |> Workflow.add(:dep, WorkflowWorker.new(args(run_id, "dep"), schedule_in: 3600))
          |> Workflow.add(:dependent, WorkflowWorker.new(args(run_id, "dependent")), deps: [:dep])
          |> Workflow.insert()

        dependent_id = job_named(jobs, "dependent").id
        dep_id = job_named(jobs, "dep").id

        # Nothing is visible: the dep is scheduled an hour out, the dependent
        # is suspended by the engine.
        assert PgQueue.drain_queue(@queue) == %{
                 completed: 0,
                 cancelled: 0,
                 discarded: 0,
                 retried: 0,
                 snoozed: 0
               }

        # Force-claim the suspended dependent (as the rescue poll eventually
        # would): its gate re-checks and snoozes until ~the dep's visibility
        # time — not the 5s floor — without consuming an attempt.
        :ok = Pgmq.set_vt(@queue, dependent_id, 0)
        assert %{snoozed: 1} = PgQueue.drain_queue(@queue)

        dependent = queued_message(dependent_id)
        dep = queued_message(dep_id)

        assert_in_delta DateTime.diff(dependent.vt, dep.vt), 0, 5
        assert dependent.read_ct == 0
        assert Log.events(run_id) == []
      end)
    end

    test "skips re-inserting a running or completed workflow with :unique_key", %{
      run_id: run_id
    } do
      manual(fn ->
        key = "run-#{run_id}"

        build = fn ->
          Workflow.new()
          |> Workflow.add(:a, WorkflowWorker.new(args(run_id, "a")))
          |> Workflow.add(:b, WorkflowWorker.new(args(run_id, "b")), deps: [:a])
        end

        assert length(Workflow.insert(build.(), unique_key: key)) == 2
        # In-flight: a second trigger with the same key inserts nothing.
        assert Workflow.insert(build.(), unique_key: key) == []

        PgQueue.drain_queue(@queue)

        # Completed: still skipped, so a double-trigger never runs twice.
        assert Workflow.insert(build.(), unique_key: key) == []
        assert count_with_key(key) == 2
      end)
    end

    test "a failed workflow releases its unique key to the next insert", %{run_id: run_id} do
      manual(fn ->
        key = "retriable-#{run_id}"

        failing =
          Workflow.new()
          |> Workflow.add(
            :root,
            WorkflowWorker.new(args(run_id, "root", %{"outcome" => "error"}), max_attempts: 1)
          )

        [failed_job] = Workflow.insert(failing, unique_key: key)
        PgQueue.drain_queue(@queue)
        assert %{state: :failed} = Workflow.status(failed_job)

        healthy =
          Workflow.new()
          |> Workflow.add(:root, WorkflowWorker.new(args(run_id, "root2")))

        assert [job] = Workflow.insert(healthy, unique_key: key)

        PgQueue.drain_queue(@queue)
        assert %{state: :completed} = Workflow.status(job)
      end)
    end
  end

  describe "operations" do
    test "cancel_all/1 cancels every job that has not settled", %{run_id: run_id} do
      manual(fn ->
        workflow =
          Workflow.new()
          |> Workflow.add(:a, WorkflowWorker.new(args(run_id, "a")))
          |> Workflow.add(
            :b,
            WorkflowWorker.new(args(run_id, "b"), schedule_in: 3600),
            deps: [:a]
          )
          |> Workflow.add(:c, WorkflowWorker.new(args(run_id, "c")), deps: [:b])

        jobs = Workflow.insert(workflow)

        # a completes and wakes b — but b's own schedule keeps it an hour out;
        # c stays suspended behind b.
        PgQueue.drain_queue(@queue)

        assert Workflow.cancel_all(workflow) == 2

        assert state(jobs, "a") == "completed"
        assert state(jobs, "b") == "cancelled"
        assert state(jobs, "c") == "cancelled"
        assert %{state: :cancelled} = Workflow.status(workflow)

        # Nothing is left to run — the messages went with the rows.
        assert Pgmq.list(@queue) == []
        drain()
        assert Log.events(run_id) == ["a"]
      end)
    end

    test "retry_failed/2 resumes a discard cascade", %{run_id: run_id} do
      manual(fn ->
        jobs =
          Workflow.new()
          |> Workflow.add(
            :root,
            WorkflowWorker.new(args(run_id, "root", %{"outcome" => "fail_first"}),
              max_attempts: 1
            )
          )
          |> Workflow.add(:dep, WorkflowWorker.new(args(run_id, "dep")), deps: [:root])
          |> Workflow.insert()

        PgQueue.drain_queue(@queue)

        assert state(jobs, "root") == "discarded"
        assert state(jobs, "dep") == "cancelled"

        # Target resolved from any member job; the cascade-cancelled dependent
        # is retried along with the failed root.
        assert Workflow.retry_failed(job_named(jobs, "root")) == 2

        PgQueue.drain_queue(@queue)

        assert state(jobs, "root") == "completed"
        assert state(jobs, "dep") == "completed"
        assert Log.events(run_id) == ["root", "root", "dep"]
      end)
    end

    test "retry_failed/2 with :names retries only that subtree", %{run_id: run_id} do
      manual(fn ->
        jobs =
          Workflow.new()
          |> Workflow.add(
            :root_a,
            WorkflowWorker.new(args(run_id, "root_a", %{"outcome" => "fail_first"}),
              max_attempts: 1
            )
          )
          |> Workflow.add(:dep_a, WorkflowWorker.new(args(run_id, "dep_a")), deps: [:root_a])
          |> Workflow.add(
            :root_b,
            WorkflowWorker.new(args(run_id, "root_b", %{"outcome" => "cancel"}))
          )
          |> Workflow.add(:dep_b, WorkflowWorker.new(args(run_id, "dep_b")), deps: [:root_b])
          |> Workflow.insert()

        PgQueue.drain_queue(@queue)

        workflow_id = hd(jobs).meta["workflow_id"]
        assert Workflow.retry_failed(workflow_id, names: [:root_a]) == 2

        PgQueue.drain_queue(@queue)

        assert state(jobs, "root_a") == "completed"
        assert state(jobs, "dep_a") == "completed"
        assert state(jobs, "root_b") == "cancelled"
        assert state(jobs, "dep_b") == "cancelled"
      end)
    end

    test "status/1 rolls up progress and per-node states", %{run_id: run_id} do
      manual(fn ->
        workflow =
          Workflow.new()
          |> Workflow.add(:a, WorkflowWorker.new(args(run_id, "a")))
          |> Workflow.add(:b, WorkflowWorker.new(args(run_id, "b")), deps: [:a])

        Workflow.insert(workflow)

        assert %{state: :running, counts: %{pending: 2}} = Workflow.status(workflow)

        PgQueue.drain_queue(@queue)

        assert %{
                 state: :completed,
                 counts: %{completed: 2},
                 nodes: %{"a" => :completed, "b" => :completed}
               } = Workflow.status(workflow)
      end)
    end

    test "status/1 reports :failed once a discard cascade settles", %{run_id: run_id} do
      manual(fn ->
        jobs =
          Workflow.new()
          |> Workflow.add(
            :root,
            WorkflowWorker.new(args(run_id, "root", %{"outcome" => "error"}), max_attempts: 1)
          )
          |> Workflow.add(:dep, WorkflowWorker.new(args(run_id, "dep")), deps: [:root])
          |> Workflow.insert()

        PgQueue.drain_queue(@queue)

        workflow_id = hd(jobs).meta["workflow_id"]

        assert %{state: :failed, counts: %{discarded: 1, cancelled: 1}} =
                 Workflow.status(workflow_id)
      end)
    end

    test "status/1 returns nil for an unknown workflow id" do
      assert Workflow.status("wf-unknown-#{System.unique_integer([:positive])}") == nil
    end

    test "workflow operations reject a job that is not in a workflow" do
      job = %PgQueue.Job{
        id: 0,
        queue: @queue,
        worker: WorkflowWorker,
        args: %{},
        max_attempts: 1,
        meta: %{}
      }

      assert_raise ArgumentError, ~r/not part of a workflow/, fn ->
        Workflow.status(job)
      end
    end
  end

  # --- helpers ------------------------------------------------------------

  defp args(run_id, label, extra \\ %{}) do
    Map.merge(%{"run_id" => run_id, "label" => label}, extra)
  end

  defp manual(fun), do: with_testing_mode(:manual, fun)

  defp drain(opts \\ []) do
    PgQueue.drain_queue(@queue, Keyword.merge([with_scheduled: true], opts))
  end

  defp job_named(jobs, name) do
    Enum.find(jobs, fn job -> job.meta["name"] == name end)
  end

  # The engine's view of a member job, from the workflow state tables.
  defp view_of(%PgQueue.Job{} = job) do
    name = job.meta["name"]

    job
    |> Workflow.all_jobs()
    |> Enum.find(fn view -> view.name == name end)
  end

  defp state(jobs, name), do: jobs |> job_named(name) |> view_of() |> Map.fetch!(:state)

  defp error(jobs, name), do: jobs |> job_named(name) |> view_of() |> Map.fetch!(:error)

  defp queued_message(msg_id) do
    Enum.find(Pgmq.list(@queue), fn message -> message.msg_id == msg_id end)
  end

  defp count_with_key(key) do
    %{rows: [[count]]} =
      TestRepo.query!(
        "SELECT count(*) FROM pgqueue.workflow_jobs j " <>
          "JOIN pgqueue.workflows w ON w.id = j.workflow_id WHERE w.unique_key = $1",
        [key]
      )

    count
  end
end

defmodule PgQueue.CompositionTest.PlainWorker do
  @moduledoc false
  use PgQueue.Worker, queue: :composition_test

  @impl PgQueue.Worker
  def perform(_job), do: :ok
end

defmodule PgQueue.CompositionTest.BadSendWorker do
  @moduledoc false
  use PgQueue.Workflow, queue: :composition_test

  alias PgQueue.CompositionTest.{PlainWorker, WorkflowWorker}

  # Malformed `:send` directives that args cannot express.
  @impl PgQueue.Workflow
  def process(%PgQueue.Job{args: %{"result" => result}}) do
    case result do
      "plain_worker" ->
        {:ok, nil, send: [PlainWorker.new(%{})]}

      "duplicate_names" ->
        {:ok, nil, send: [{:a, WorkflowWorker.new(%{})}, {"a", WorkflowWorker.new(%{})}]}

      "slash_name" ->
        {:ok, nil, send: [{"a/b", WorkflowWorker.new(%{})}]}

      "not_a_job" ->
        {:ok, nil, send: [%{"args" => %{}}]}

      "not_a_list" ->
        {:ok, nil, send: WorkflowWorker.new(%{})}
    end
  end
end

defmodule PgQueue.CompositionTest.SendOtherQueueWorker do
  @moduledoc false
  use PgQueue.Workflow, queue: :composition_test

  alias PgQueue.CompositionTest.{Log, OtherQueueWorker}

  @impl PgQueue.Workflow
  def process(%PgQueue.Job{args: %{"run_id" => run_id}}) do
    Log.append(run_id, "plan")
    {:ok, nil, send: [OtherQueueWorker.new(%{"run_id" => run_id, "label" => "elsewhere"})]}
  end
end

defmodule PgQueue.WorkflowSendTest do
  @moduledoc """
  Covers dynamic fan-out — LangGraph's `Send`: jobs a running job adds to the
  graph, the deferred fan-in that waits for all of them, how sending composes
  with routing and with failures, nested fan-out, and the validation of what
  can be sent.
  """
  use PgQueue.QueueCase, async: false

  import PgQueue.Testing, only: [with_testing_mode: 2]

  alias PgQueue.CompositionTest.{BadSendWorker, Log, SendOtherQueueWorker, WorkflowWorker}
  alias PgQueue.Pgmq
  alias PgQueue.Workflow

  # The failure-path tests crash jobs on purpose; keep their logs out of the run.
  @moduletag :capture_log

  @queue :composition_test

  setup do
    Pgmq.create(@queue)
    Pgmq.create(:composition_other)
    Log.setup()
    {:ok, run_id: System.unique_integer([:positive])}
  end

  test "map-reduce: sent jobs run after the sender, the fan-in after all of them", %{
    run_id: run_id
  } do
    manual(fn ->
      jokes = for subject <- ["cats", "dogs", "owls"], do: joke(subject)

      workflow =
        Workflow.new(reducers: [jokes: :append])
        |> Workflow.add(:plan, job(run_id, "plan", %{"send" => jokes}))
        |> Workflow.add(:best, job(run_id, "best", %{"read_state" => true}), deps: [:plan])

      jobs = Workflow.insert(workflow)
      PgQueue.drain_queue(@queue)

      events = Log.events(run_id)
      assert hd(events) == "plan"
      assert List.last(events) == "best"
      assert Enum.sort(events) == ["best", "cats", "dogs", "owls", "plan"]

      # The fan-in saw every sent job's write.
      state = Workflow.get_recorded(hd(jobs), :best)["state"]
      assert Enum.sort(state["jokes"]) == ["cats", "dogs", "owls"]

      assert %{
               state: :completed,
               nodes: %{"plan/0" => :completed, "plan/1" => :completed, "plan/2" => :completed}
             } = Workflow.status(workflow)

      # Sent jobs hang off the sender, and the fan-in now waits on them too.
      assert view(jobs, "plan/1").deps == ["plan"]
      assert view(jobs, "best").deps == ["plan", "plan/0", "plan/1", "plan/2"]
      assert Workflow.get_recorded(hd(jobs), "plan/2")["label"] == "owls"
    end)
  end

  test "{name, job} pairs name the sent jobs", %{run_id: run_id} do
    manual(fn ->
      workflow =
        Workflow.new()
        |> Workflow.add(
          :plan,
          job(run_id, "plan", %{"send" => %{"cats" => joke("cats"), "dogs" => joke("dogs")}})
        )

      Workflow.insert(workflow)
      PgQueue.drain_queue(@queue)

      assert %{nodes: %{"plan/cats" => :completed, "plan/dogs" => :completed}} =
               Workflow.status(workflow)
    end)
  end

  test "with goto, the sent jobs feed only the dependents routed to", %{run_id: run_id} do
    manual(fn ->
      workflow =
        Workflow.new()
        |> Workflow.add(
          :plan,
          job(run_id, "plan", %{"goto" => "chosen", "send" => [joke("x"), joke("y")]})
        )
        |> Workflow.add(:chosen, job(run_id, "chosen"), deps: [:plan])
        |> Workflow.add(:other, job(run_id, "other"), deps: [:plan])

      jobs = Workflow.insert(workflow)
      PgQueue.drain_queue(@queue)

      events = Log.events(run_id)
      assert List.last(events) == "chosen"
      assert Enum.sort(events) == ["chosen", "plan", "x", "y"]

      assert %{nodes: %{"other" => :skipped, "plan/0" => :completed}} = Workflow.status(workflow)
      # The routing decision includes the sent jobs; the skipped dependent
      # never waited on them.
      assert view(jobs, "plan").routes == ["chosen", "plan/0", "plan/1"]
      assert view(jobs, "other").deps == ["plan"]
    end)
  end

  test "sent jobs run even when the sender routes nowhere", %{run_id: run_id} do
    manual(fn ->
      workflow =
        Workflow.new()
        |> Workflow.add(:plan, job(run_id, "plan", %{"goto" => [], "send" => [joke("x")]}))
        |> Workflow.add(:after, job(run_id, "after"), deps: [:plan])

      Workflow.insert(workflow)
      PgQueue.drain_queue(@queue)

      assert Log.events(run_id) == ["plan", "x"]

      assert %{state: :completed, nodes: %{"after" => :skipped, "plan/0" => :completed}} =
               Workflow.status(workflow)
    end)
  end

  test "a sent job can fan out again; the fan-in waits for the whole tree", %{run_id: run_id} do
    manual(fn ->
      nested = %{"label" => "mid", "send" => [joke("leaf1"), joke("leaf2")]}

      workflow =
        Workflow.new()
        |> Workflow.add(:plan, job(run_id, "plan", %{"send" => [nested]}))
        |> Workflow.add(:join, job(run_id, "join"), deps: [:plan])

      jobs = Workflow.insert(workflow)
      PgQueue.drain_queue(@queue)

      events = Log.events(run_id)
      assert Enum.take(events, 2) == ["plan", "mid"]
      assert List.last(events) == "join"

      assert %{nodes: %{"plan/0/0" => :completed, "plan/0/1" => :completed}} =
               Workflow.status(workflow)

      assert view(jobs, "join").deps == ["plan", "plan/0", "plan/0/0", "plan/0/1"]
    end)
  end

  test "sent jobs may target another queue", %{run_id: run_id} do
    manual(fn ->
      workflow =
        Workflow.new()
        |> Workflow.add(:plan, SendOtherQueueWorker.new(%{"run_id" => run_id}))
        |> Workflow.add(:join, job(run_id, "join"), deps: [:plan])

      Workflow.insert(workflow)

      # Plain drains, queue by queue: each only finds what the previous woke.
      PgQueue.drain_queue(@queue)
      PgQueue.drain_queue(:composition_other)
      PgQueue.drain_queue(@queue)

      assert Log.events(run_id) == ["plan", "elsewhere", "join"]
    end)
  end

  test "a failing sent job cascades into the fan-in, and retry resumes it", %{run_id: run_id} do
    manual(fn ->
      flaky = %{"label" => "flaky", "outcome" => "fail_first", "max_attempts" => 1}

      workflow =
        Workflow.new()
        |> Workflow.add(:plan, job(run_id, "plan", %{"send" => [joke("ok"), flaky]}))
        |> Workflow.add(:join, job(run_id, "join"), deps: [:plan])

      Workflow.insert(workflow)
      PgQueue.drain_queue(@queue)

      assert %{state: :failed, nodes: %{"plan/1" => :discarded, "join" => :cancelled}} =
               Workflow.status(workflow)

      assert Workflow.retry_failed(workflow) == 2
      PgQueue.drain_queue(@queue)

      assert %{state: :completed, nodes: %{"plan/1" => :completed, "join" => :completed}} =
               Workflow.status(workflow)

      assert List.last(Log.events(run_id)) == "join"
    end)
  end

  test "malformed sends fail the attempt", %{run_id: run_id} do
    manual(fn ->
      for result <- ~w(plain_worker duplicate_names slash_name not_a_job not_a_list) do
        workflow =
          Workflow.new()
          |> Workflow.add(
            :a,
            BadSendWorker.new(%{"run_id" => run_id, "result" => result}, max_attempts: 1)
          )

        Workflow.insert(workflow)
        PgQueue.drain_queue(@queue)

        assert %{nodes: %{"a" => :discarded} = nodes} = Workflow.status(workflow), result
        assert map_size(nodes) == 1, result
      end
    end)
  end

  # --- helpers ------------------------------------------------------------

  defp job(run_id, label, extra \\ %{}) do
    WorkflowWorker.new(Map.merge(%{"run_id" => run_id, "label" => label}, extra))
  end

  defp joke(subject), do: %{"label" => subject, "update" => %{"jokes" => [subject]}}

  defp manual(fun), do: with_testing_mode(:manual, fun)

  defp view(jobs, name) do
    jobs
    |> hd()
    |> Workflow.all_jobs()
    |> Enum.find(&(&1.name == name))
  end
end

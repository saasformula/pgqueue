defmodule PgQueue.CompositionTest.TravelRoutes do
  @moduledoc false

  # Routes to whatever the shared state names as "next".
  def by_state(_value, state), do: state["next"]
end

defmodule PgQueue.WorkflowTimeTravelTest do
  @moduledoc """
  Covers the checkpoint history and time travel — LangGraph's
  `get_state_history` and replay/fork: one checkpoint per settling or
  state-changing transaction (with its writes, settled jobs and state), and
  `replay/3` restoring an earlier step's state and re-running everything that
  settled after it, optionally forking with a state update.
  """
  use PgQueue.QueueCase, async: false

  import PgQueue.Testing, only: [with_testing_mode: 2]

  alias PgQueue.CompositionTest.{AskWorker, Log, LoopWorker, TravelRoutes, WorkflowWorker}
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

  test "every settle is a checkpoint with its writes, settled jobs and state", %{
    run_id: run_id
  } do
    manual(fn ->
      workflow =
        Workflow.new(state: %{trace: []}, reducers: [trace: :append])
        |> Workflow.add(:a, job(run_id, "a", %{"update" => %{"trace" => ["a"]}}))
        |> Workflow.add(:b, job(run_id, "b", %{"update" => %{"trace" => ["b"]}}), deps: [:a])
        |> Workflow.add(:c, job(run_id, "c"), deps: [:b])

      Workflow.insert(workflow)
      PgQueue.drain_queue(@queue)

      assert [
               %{step: 3, source: :job, name: "c", writes: nil, settled: %{"c" => "completed"}},
               %{step: 2, source: :job, name: "b", writes: %{"trace" => ["b"]}},
               %{step: 1, source: :job, name: "a", settled: %{"a" => "completed"}},
               %{step: 0, source: :input, name: nil, settled: %{}}
             ] = history = Workflow.history(workflow)

      # The state after each step, carried forward where a step wrote none.
      assert Enum.map(history, & &1.state["trace"]) == [["a", "b"], ["a", "b"], ["a"], []]
      assert %{step: 3} = Workflow.status(workflow)
      assert [%{step: 3}] = Workflow.history(workflow, limit: 1)
    end)
  end

  test "a failure and the cascade it causes settle in one step", %{run_id: run_id} do
    manual(fn ->
      workflow =
        Workflow.new()
        |> Workflow.add(:root, job(run_id, "root", %{"outcome" => "error"}, max_attempts: 1))
        |> Workflow.add(:dep, job(run_id, "dep"), deps: [:root])

      Workflow.insert(workflow)
      PgQueue.drain_queue(@queue)

      assert [%{step: 1, settled: %{"root" => "discarded", "dep" => "cancelled"}} | _] =
               Workflow.history(workflow)
    end)
  end

  test "state updates, pauses, resumes, cancels and retries are checkpointed", %{
    run_id: run_id
  } do
    manual(fn ->
      workflow =
        Workflow.new()
        |> Workflow.add(
          :ask,
          AskWorker.new(%{"run_id" => run_id, "label" => "ask", "ask" => ["?"]})
        )
        |> Workflow.add(
          :flaky,
          job(run_id, "flaky", %{"outcome" => "fail_first"}, max_attempts: 1)
        )

      Workflow.insert(workflow)
      {:ok, _} = Workflow.update_state(workflow, %{note: "hi"})
      PgQueue.drain_queue(@queue)
      :ok = Workflow.resume(workflow, %{ask: "yes"})
      Workflow.retry_failed(workflow)
      Workflow.cancel_all(workflow)

      sources = workflow |> Workflow.history() |> Enum.map(& &1.source) |> Enum.reverse()
      assert sources -- [:job] == [:input, :update, :interrupt, :resume, :retry, :cancel]
      assert hd(Workflow.history(workflow)).state["note"] == "hi"
    end)
  end

  test "replay/3 re-runs everything after the step, from the state then", %{run_id: run_id} do
    manual(fn ->
      workflow =
        Workflow.new(state: %{trace: []}, reducers: [trace: :append])
        |> Workflow.add(:a, job(run_id, "a", %{"update" => %{"trace" => ["a"]}}))
        |> Workflow.add(:b, job(run_id, "b", %{"update" => %{"trace" => ["b"]}}), deps: [:a])
        |> Workflow.add(:c, job(run_id, "c", %{"update" => %{"trace" => ["c"]}}), deps: [:b])

      jobs = Workflow.insert(workflow)
      PgQueue.drain_queue(@queue)

      # Back to just after a: b and c run again; a keeps its result.
      assert Workflow.replay(workflow, 1) == {:ok, 2}
      assert Workflow.get_state(workflow) == %{"trace" => ["a"]}

      assert %{state: :running, nodes: %{"a" => :completed, "b" => :pending}} =
               Workflow.status(workflow)

      PgQueue.drain_queue(@queue)

      assert Log.events(run_id) == ~w(a b c b c)
      assert Workflow.get_state(workflow) == %{"trace" => ["a", "b", "c"]}
      assert %{state: :completed} = Workflow.status(workflow)
      assert Workflow.get_recorded(hd(jobs), :a)["label"] == "a"

      # The history kept the original timeline and marks the branch point.
      assert [_c, _b, %{source: :replay, state: %{"trace" => ["a"]}} | _rest] =
               Workflow.history(workflow)
    end)
  end

  test "replay/3 with an update forks: a router decides differently", %{run_id: run_id} do
    manual(fn ->
      workflow =
        Workflow.new(state: %{next: "left"})
        |> Workflow.add(:pick, job(run_id, "pick"), route: &TravelRoutes.by_state/2)
        |> Workflow.add(:left, job(run_id, "left"), deps: [:pick])
        |> Workflow.add(:right, job(run_id, "right"), deps: [:pick])

      Workflow.insert(workflow)
      PgQueue.drain_queue(@queue)
      assert %{nodes: %{"left" => :completed, "right" => :skipped}} = Workflow.status(workflow)

      assert {:ok, 3} = Workflow.replay(workflow, 0, update: %{next: "right"})
      PgQueue.drain_queue(@queue)

      assert Log.events(run_id) == ~w(pick left pick right)

      assert %{state: :completed, nodes: %{"left" => :skipped, "right" => :completed}} =
               Workflow.status(workflow)
    end)
  end

  test "replay/3 asks interrupts again", %{run_id: run_id} do
    manual(fn ->
      workflow =
        Workflow.new()
        |> Workflow.add(
          :ask,
          AskWorker.new(%{"run_id" => run_id, "label" => "ask", "ask" => ["?"]})
        )

      jobs = Workflow.insert(workflow)
      PgQueue.drain_queue(@queue)
      :ok = Workflow.resume(workflow, %{ask: "first"})
      PgQueue.drain_queue(@queue)
      assert Workflow.get_recorded(hd(jobs), :ask) == ["first"]

      {:ok, 1} = Workflow.replay(workflow, 0)
      PgQueue.drain_queue(@queue)
      assert %{state: :interrupted} = Workflow.status(workflow)

      :ok = Workflow.resume(workflow, %{ask: "second"})
      PgQueue.drain_queue(@queue)
      assert Workflow.get_recorded(hd(jobs), :ask) == ["second"]
    end)
  end

  test "replay/3 restores the loop count and re-sends dropped jobs", %{run_id: run_id} do
    manual(fn ->
      workflow =
        Workflow.new(reducers: [runs: :merge, trace: :append])
        |> Workflow.add(
          :plan,
          LoopWorker.new(%{
            "run_id" => run_id,
            "label" => "plan",
            "send" => [%{"label" => "kid"}]
          })
        )
        |> Workflow.add(
          :join,
          LoopWorker.new(%{
            "run_id" => run_id,
            "label" => "join",
            "times" => 1,
            "goto" => "plan"
          }),
          deps: [:plan]
        )

      Workflow.insert(workflow)
      PgQueue.drain_queue(@queue)
      assert Workflow.remaining_loops(workflow) == 24

      {:ok, 2} = Workflow.replay(workflow, 0)
      assert Workflow.remaining_loops(workflow) == 25
      assert %{nodes: nodes} = Workflow.status(workflow)
      assert Map.keys(nodes) |> Enum.sort() == ["join", "plan"]

      PgQueue.drain_queue(@queue)

      assert %{state: :completed, nodes: %{"plan/0" => :completed}} = Workflow.status(workflow)
      assert Enum.frequencies(Log.events(run_id)) == %{"plan" => 4, "kid" => 4, "join" => 4}
    end)
  end

  test "replay/3 rejects an unknown step or workflow", %{run_id: run_id} do
    manual(fn ->
      workflow = Workflow.add(Workflow.new(), :a, job(run_id, "a"))
      Workflow.insert(workflow)

      assert Workflow.replay(workflow, 99) == {:error, :unknown_step}
      assert Workflow.replay("wf-missing-#{System.unique_integer()}", 0) == {:error, :not_found}
    end)
  end

  # --- helpers ------------------------------------------------------------

  defp job(run_id, label, extra \\ %{}, opts \\ []) do
    WorkflowWorker.new(Map.merge(%{"run_id" => run_id, "label" => label}, extra), opts)
  end

  defp manual(fun), do: with_testing_mode(:manual, fun)
end

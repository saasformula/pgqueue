defmodule PgQueue.CompositionTest.AskWorker do
  @moduledoc false
  use PgQueue.Workflow, queue: :composition_test

  alias PgQueue.CompositionTest.Log
  alias PgQueue.Workflow

  # Asks each question in args "ask", in order, through Workflow.interrupt/1
  # and records the answers.
  @impl PgQueue.Workflow
  def process(%PgQueue.Job{args: args}) do
    Log.append(args["run_id"], args["label"])
    answers = Enum.map(args["ask"] || [], &Workflow.interrupt/1)
    {:ok, answers, update: %{"answers" => answers}}
  end
end

defmodule PgQueue.CompositionTest.BadAskWorker do
  @moduledoc false
  use PgQueue.Workflow, queue: :composition_test

  @impl PgQueue.Workflow
  def process(_job), do: {:ok, PgQueue.Workflow.interrupt({:not, :json})}
end

defmodule PgQueue.WorkflowInterruptTest do
  @moduledoc """
  Covers human-in-the-loop — LangGraph's `interrupt()` / `Command(resume:)`
  and static breakpoints: pausing a job without spending attempts, resuming it
  with an answer (several in call order, several jobs at once, with a state
  update), `interrupt_before:` / `interrupt_after:`, breakpoints re-arming on
  every loop iteration, and how pauses interact with the rescue poll and
  `cancel_all/1`.
  """
  use PgQueue.QueueCase, async: false

  import PgQueue.Testing, only: [with_testing_mode: 2]

  alias PgQueue.CompositionTest.{AskWorker, BadAskWorker, Log, LoopWorker, WorkflowWorker}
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

  test "interrupt/1 pauses the job; resume/3 re-runs it with the answer", %{run_id: run_id} do
    manual(fn ->
      workflow =
        Workflow.new()
        |> Workflow.add(:draft, runner(run_id, "draft"))
        |> Workflow.add(:approve, ask(run_id, "approve", [%{question: "publish?"}]),
          deps: [:draft]
        )
        |> Workflow.add(:publish, runner(run_id, "publish"), deps: [:approve])

      jobs = Workflow.insert(workflow)
      PgQueue.drain_queue(@queue)

      assert Log.events(run_id) == ["draft", "approve"]

      assert %{state: :interrupted, nodes: %{"approve" => :interrupted, "publish" => :pending}} =
               Workflow.status(workflow)

      assert Workflow.interrupts(workflow) == [
               %{name: "approve", kind: :interrupt, value: %{"question" => "publish?"}}
             ]

      # Paused, not failed: the message waits without spending the attempt.
      approve_id = job_named(jobs, "approve").id
      assert %{read_ct: 0} = Enum.find(Pgmq.list(@queue), &(&1.msg_id == approve_id))

      assert Workflow.resume(workflow, %{approve: "yes"}) == :ok
      PgQueue.drain_queue(@queue)

      assert Log.events(run_id) == ["draft", "approve", "approve", "publish"]
      assert %{state: :completed} = Workflow.status(workflow)
      assert Workflow.get_recorded(hd(jobs), :approve) == ["yes"]
      assert Workflow.interrupts(workflow) == []
    end)
  end

  test "several interrupts in one job are answered in call order", %{run_id: run_id} do
    manual(fn ->
      workflow =
        Workflow.new()
        |> Workflow.add(:form, ask(run_id, "form", ["name?", "age?"]))

      jobs = Workflow.insert(workflow)
      PgQueue.drain_queue(@queue)
      assert [%{value: "name?"}] = Workflow.interrupts(workflow)

      :ok = Workflow.resume(workflow, %{form: "Ann"})
      PgQueue.drain_queue(@queue)
      assert [%{value: "age?"}] = Workflow.interrupts(workflow)

      :ok = Workflow.resume(workflow, %{form: 41})
      PgQueue.drain_queue(@queue)

      assert Workflow.get_recorded(hd(jobs), :form) == ["Ann", 41]
      assert Log.events(run_id) == ["form", "form", "form"]
    end)
  end

  test "parallel interrupts resume together, with a state update", %{run_id: run_id} do
    manual(fn ->
      workflow =
        Workflow.new()
        |> Workflow.add(:legal, ask(run_id, "legal", ["ok?"]))
        |> Workflow.add(:finance, ask(run_id, "finance", ["ok?"]))
        |> Workflow.add(:ship, runner(run_id, "ship"), deps: [:legal, :finance])

      Workflow.insert(workflow)
      PgQueue.drain_queue(@queue)

      assert workflow |> Workflow.interrupts() |> Enum.map(& &1.name) |> Enum.sort() ==
               ["finance", "legal"]

      assert Workflow.resume(workflow, %{legal: true, finance: true}, update: %{signed_by: "ann"}) ==
               :ok

      PgQueue.drain_queue(@queue)

      assert List.last(Log.events(run_id)) == "ship"
      assert %{state: :completed} = Workflow.status(workflow)
      assert Workflow.get_state(workflow)["signed_by"] == "ann"
    end)
  end

  test "resume/3 is all-or-nothing", %{run_id: run_id} do
    manual(fn ->
      workflow =
        Workflow.new()
        |> Workflow.add(:asked, ask(run_id, "asked", ["?"]))
        |> Workflow.add(:plain, runner(run_id, "plain"))

      Workflow.insert(workflow)
      PgQueue.drain_queue(@queue)

      assert Workflow.resume(workflow, %{asked: 1, plain: 2}) ==
               {:error, {:not_interrupted, ["plain"]}}

      # Nothing was resumed.
      assert [%{name: "asked"}] = Workflow.interrupts(workflow)

      assert Workflow.resume("wf-missing-#{System.unique_integer()}", %{a: 1}) ==
               {:error, :not_found}
    end)
  end

  test "the rescue poll re-snoozes a paused job without running it", %{run_id: run_id} do
    manual(fn ->
      jobs =
        Workflow.new()
        |> Workflow.add(:q, ask(run_id, "q", ["?"]))
        |> Workflow.insert()

      PgQueue.drain_queue(@queue)

      # As if the rescue interval elapsed: claim it again.
      :ok = Pgmq.set_vt(@queue, hd(jobs).id, 0)
      assert %{snoozed: 1} = PgQueue.drain_queue(@queue)

      assert Log.events(run_id) == ["q"]
      assert %{read_ct: 0} = hd(Pgmq.list(@queue))
    end)
  end

  test "interrupt_before pauses a job before it runs", %{run_id: run_id} do
    manual(fn ->
      workflow =
        Workflow.new()
        |> Workflow.add(:draft, runner(run_id, "draft"))
        |> Workflow.add(:publish, runner(run_id, "publish"),
          deps: [:draft],
          interrupt_before: true
        )

      Workflow.insert(workflow)
      PgQueue.drain_queue(@queue)

      assert Log.events(run_id) == ["draft"]
      assert Workflow.interrupts(workflow) == [%{name: "publish", kind: :before, value: nil}]

      :ok = Workflow.resume(workflow, %{publish: nil})
      PgQueue.drain_queue(@queue)

      assert Log.events(run_id) == ["draft", "publish"]
      assert %{state: :completed} = Workflow.status(workflow)
    end)
  end

  test "interrupt_after holds a completed job's dependents", %{run_id: run_id} do
    manual(fn ->
      workflow =
        Workflow.new()
        |> Workflow.add(:draft, runner(run_id, "draft"), interrupt_after: true)
        |> Workflow.add(:publish, runner(run_id, "publish"), deps: [:draft])

      Workflow.insert(workflow)
      PgQueue.drain_queue(@queue)

      assert Log.events(run_id) == ["draft"]

      assert %{state: :interrupted, nodes: %{"draft" => :interrupted}} =
               Workflow.status(workflow)

      assert Workflow.interrupts(workflow) == [%{name: "draft", kind: :after, value: nil}]

      :ok = Workflow.resume(workflow, %{draft: nil})
      PgQueue.drain_queue(@queue)

      assert Log.events(run_id) == ["draft", "publish"]
      assert %{state: :completed, nodes: %{"draft" => :completed}} = Workflow.status(workflow)
    end)
  end

  test "breakpoints re-arm on every loop iteration", %{run_id: run_id} do
    manual(fn ->
      workflow =
        Workflow.new(reducers: [runs: :merge, trace: :append])
        |> Workflow.add(
          :agent,
          LoopWorker.new(%{
            "run_id" => run_id,
            "label" => "agent",
            "times" => 1,
            "goto" => "tools",
            "then" => []
          })
        )
        |> Workflow.add(
          :tools,
          LoopWorker.new(%{
            "run_id" => run_id,
            "label" => "tools",
            "times" => 9,
            "goto" => "agent"
          }),
          deps: [:agent],
          interrupt_before: true
        )

      Workflow.insert(workflow)
      PgQueue.drain_queue(@queue)
      assert Log.events(run_id) == ["agent"]

      :ok = Workflow.resume(workflow, %{tools: nil})
      PgQueue.drain_queue(@queue)

      # tools looped back; the next iteration's agent answered without tools.
      assert Log.events(run_id) == ["agent", "tools", "agent"]
      assert %{state: :completed, nodes: %{"tools" => :skipped}} = Workflow.status(workflow)
    end)
  end

  test "cancel_all/1 clears pauses", %{run_id: run_id} do
    manual(fn ->
      workflow =
        Workflow.new()
        |> Workflow.add(:held, runner(run_id, "held"), interrupt_after: true)
        |> Workflow.add(:asked, ask(run_id, "asked", ["?"]))
        |> Workflow.add(:after, runner(run_id, "after"), deps: [:held])

      Workflow.insert(workflow)
      PgQueue.drain_queue(@queue)
      assert length(Workflow.interrupts(workflow)) == 2

      assert Workflow.cancel_all(workflow) == 2

      assert Workflow.interrupts(workflow) == []
      assert %{state: :cancelled, nodes: %{"held" => :completed}} = Workflow.status(workflow)
    end)
  end

  test "interrupt/1 refuses a value that is not JSON, and runs only inside a workflow job" do
    manual(fn ->
      workflow = Workflow.add(Workflow.new(), :bad, BadAskWorker.new(%{}, max_attempts: 1))

      Workflow.insert(workflow)
      PgQueue.drain_queue(@queue)

      assert %{nodes: %{"bad" => :discarded}} = Workflow.status(workflow)
    end)

    assert_raise ArgumentError, ~r/only be called while a workflow job runs/, fn ->
      Workflow.interrupt("?")
    end
  end

  # --- helpers ------------------------------------------------------------

  defp ask(run_id, label, questions) do
    AskWorker.new(%{"run_id" => run_id, "label" => label, "ask" => questions})
  end

  defp runner(run_id, label), do: WorkflowWorker.new(%{"run_id" => run_id, "label" => label})

  defp manual(fun), do: with_testing_mode(:manual, fun)

  defp job_named(jobs, name), do: Enum.find(jobs, &(&1.meta["name"] == name))
end

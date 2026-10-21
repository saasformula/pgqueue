defmodule PgQueue.CompositionTest.EmitWorker do
  @moduledoc false
  use PgQueue.Workflow, queue: :composition_test

  alias PgQueue.Workflow

  # Emits each of args "emit" as a custom event, then completes.
  @impl PgQueue.Workflow
  def process(%PgQueue.Job{args: args} = job) do
    Enum.each(args["emit"] || [], &Workflow.emit(job, &1))
    {:ok, nil, update: %{"done" => [args["label"]]}}
  end
end

defmodule PgQueue.WorkflowStreamTest do
  @moduledoc """
  Covers streaming — LangGraph's `stream()` / stream writer / `invoke()`: the
  event log (one step event per checkpoint, plus custom events from
  `emit/2`), the `events/2` cursor, `stream/2` catching up and following a
  run until it stops, `await/2`, and pushing events to subscribers through
  the notifier.
  """
  use PgQueue.QueueCase, async: false

  import PgQueue.Testing, only: [with_testing_mode: 2]

  alias PgQueue.CompositionTest.{AskWorker, EmitWorker, Log, WorkflowWorker}
  alias PgQueue.Pgmq
  alias PgQueue.Workflow

  @queue :composition_test

  setup do
    Pgmq.create(@queue)
    Log.setup()
    {:ok, run_id: System.unique_integer([:positive])}
  end

  test "every checkpoint is a step event, in order, with its writes and state", %{
    run_id: run_id
  } do
    manual(fn ->
      workflow = chain(run_id)
      Workflow.insert(workflow)
      PgQueue.drain_queue(@queue)

      assert [
               %{kind: :step, step: 0, source: :input, state: %{"done" => []}},
               %{kind: :step, step: 1, name: "a", writes: %{"done" => ["a"]}},
               %{kind: :step, step: 2, name: "b", settled: %{"b" => "completed"}},
               %{kind: :step, step: 3, name: "c", state: %{"done" => ["a", "b", "c"]}}
             ] = events = Workflow.events(workflow)

      # The id is the cursor.
      [first | rest] = events
      assert Workflow.events(workflow, after: first.id) == rest
      assert Workflow.events(workflow, after: first.id, limit: 1) == [hd(rest)]
    end)
  end

  test "emit/2 publishes custom events, from a job or from outside" do
    manual(fn ->
      workflow =
        Workflow.new()
        |> Workflow.add(
          :a,
          EmitWorker.new(%{"label" => "a", "emit" => [%{pct: 50}, %{pct: 100}]})
        )

      Workflow.insert(workflow)
      PgQueue.drain_queue(@queue)
      :ok = Workflow.emit(workflow, "from outside")

      assert [
               %{kind: :step, step: 0},
               %{kind: :custom, name: "a", data: %{"pct" => 50}},
               %{kind: :custom, name: "a", data: %{"pct" => 100}},
               %{kind: :step, step: 1, name: "a"},
               %{kind: :custom, name: nil, data: "from outside"}
             ] = Workflow.events(workflow)
    end)
  end

  test "stream/2 catches up and ends once the workflow stopped running", %{run_id: run_id} do
    manual(fn ->
      workflow = chain(run_id)
      Workflow.insert(workflow)
      PgQueue.drain_queue(@queue)

      assert workflow |> Workflow.stream() |> Enum.map(& &1.step) == [0, 1, 2, 3]

      # From a cursor: only what came after it.
      [_, second | _] = Workflow.events(workflow)
      assert workflow |> Workflow.stream(after: second.id) |> Enum.map(& &1.step) == [2, 3]
    end)
  end

  test "stream/2 follows a running workflow live", %{run_id: run_id} do
    manual(fn ->
      workflow = chain(run_id)
      Workflow.insert(workflow)

      runner =
        Task.async(fn ->
          for _job <- 1..3 do
            Process.sleep(20)
            Pgmq.read(@queue, 60, 1) |> Enum.each(&PgQueue.execute(@queue, &1))
          end
        end)

      events = workflow |> Workflow.stream(poll: 5, timeout: 5_000) |> Enum.to_list()
      Task.await(runner)

      assert Enum.map(events, & &1.step) == [0, 1, 2, 3]
      assert List.last(events).state == %{"done" => ["a", "b", "c"]}
    end)
  end

  test "stream/2 ends when the workflow pauses for a human" do
    manual(fn ->
      workflow =
        Workflow.add(Workflow.new(), :ask, AskWorker.new(%{"label" => "ask", "ask" => ["?"]}))

      Workflow.insert(workflow)
      PgQueue.drain_queue(@queue)

      assert [%{step: 0}, %{step: 1, source: :interrupt, name: "ask"}] =
               workflow |> Workflow.stream(timeout: 1_000) |> Enum.to_list()
    end)
  end

  test "await/2 blocks until the workflow stops running", %{run_id: run_id} do
    manual(fn ->
      workflow = chain(run_id)
      Workflow.insert(workflow)

      Task.start_link(fn ->
        Process.sleep(30)
        PgQueue.drain_queue(@queue)
      end)

      assert {:ok, %{state: :completed, step: 3}} =
               Workflow.await(workflow, timeout: 5_000, poll: 5)
    end)
  end

  test "await/2 times out, or reports an unknown workflow", %{run_id: run_id} do
    manual(fn ->
      workflow =
        Workflow.add(
          Workflow.new(),
          :later,
          WorkflowWorker.new(%{"run_id" => run_id, "label" => "later"}, schedule_in: 3600)
        )

      Workflow.insert(workflow)

      assert Workflow.await(workflow, timeout: 30, poll: 5) == {:error, :timeout}
      assert Workflow.await("wf-missing-#{System.unique_integer()}") == {:error, :not_found}
    end)
  end

  test "subscribe/1 needs the notifier's registry" do
    assert Workflow.subscribe("wf-any") == {:error, :not_running}
  end

  test "the notifier pushes committed events to the workflow's subscribers", %{run_id: run_id} do
    manual(fn ->
      start_supervised!({Registry, keys: :duplicate, name: PgQueue.WorkflowRegistry})
      notifier = start_supervised!({PgQueue.Notifier, queues: []})

      workflow = chain(run_id)
      Workflow.insert(workflow)
      :ok = Workflow.subscribe(workflow)

      PgQueue.drain_queue(@queue)
      [_input, %{id: id} = event | _rest] = Workflow.events(workflow)

      # What Postgres delivers on commit (the sandbox never commits, so hand
      # the notifier the notification itself).
      send(
        notifier,
        {:notification, self(), make_ref(), Workflow.event_channel(), "#{id}:#{workflow.id}"}
      )

      workflow_id = workflow.id
      assert_receive {:pgqueue_workflow_event, ^workflow_id, ^event}

      :ok = Workflow.unsubscribe(workflow)

      send(
        notifier,
        {:notification, self(), make_ref(), Workflow.event_channel(), "#{id}:#{workflow.id}"}
      )

      refute_receive {:pgqueue_workflow_event, _, _}, 100
    end)
  end

  # --- helpers ------------------------------------------------------------

  # a -> b -> c, each appending its label to "done".
  defp chain(run_id) do
    Workflow.new(state: %{done: []}, reducers: [done: :append])
    |> Workflow.add(:a, job(run_id, "a"))
    |> Workflow.add(:b, job(run_id, "b"), deps: [:a])
    |> Workflow.add(:c, job(run_id, "c"), deps: [:b])
  end

  defp job(run_id, label) do
    WorkflowWorker.new(%{"run_id" => run_id, "label" => label, "update" => %{"done" => [label]}})
  end

  defp manual(fun), do: with_testing_mode(:manual, fun)
end

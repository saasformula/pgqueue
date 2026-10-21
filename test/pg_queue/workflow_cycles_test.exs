defmodule PgQueue.CompositionTest.LoopWorker do
  @moduledoc false
  use PgQueue.Workflow, queue: :composition_test

  alias PgQueue.CompositionTest.Log
  alias PgQueue.Workflow

  # Counts its own runs in the shared state ("runs" => %{label => n}, merged;
  # "trace" appended) and routes from its args: "goto" while it has run at
  # most "times" times, "then" afterwards (absent: no routing). "send" lists
  # child args sent as LoopWorker jobs; "block" makes a run wait for a :go
  # while a process is registered as :cycle_probe; "require" fails the run
  # until the shared state has that key.
  @impl PgQueue.Workflow
  def process(%PgQueue.Job{args: args} = job) do
    label = args["label"]
    Log.append(args["run_id"], label)
    state = Workflow.get_state(job)
    run = (get_in(state, ["runs", label]) || 0) + 1

    if args["block"] && Process.whereis(:cycle_probe) do
      send(:cycle_probe, {:blocked, self()})

      receive do
        :go -> :ok
      after
        5_000 -> raise "never released"
      end
    end

    if args["require"] && !Map.has_key?(state, args["require"]) do
      {:error, :not_ready}
    else
      complete(args, label, run)
    end
  end

  defp complete(args, label, run) do
    route =
      cond do
        run <= (args["times"] || 0) -> [goto: args["goto"]]
        Map.has_key?(args, "then") -> [goto: args["then"]]
        true -> []
      end

    sends =
      for child <- args["send"] || [] do
        __MODULE__.new(Map.put(child, "run_id", args["run_id"]))
      end

    directives = [update: %{"runs" => %{label => run}, "trace" => [label]}] ++ route
    directives = if sends == [], do: directives, else: directives ++ [send: sends]

    {:ok, run, directives}
  end
end

defmodule PgQueue.WorkflowCyclesTest do
  @moduledoc """
  Covers cycles — LangGraph's loops: routing back to the job itself or an
  ancestor re-runs it and everything downstream with the state carried over,
  supersedes in-flight runs of the previous iteration, drops and re-sends
  sent jobs, and is bounded by the recursion limit (resumable through
  `retry_failed/2`). Also covers rebuilding jobs from their stored payload.
  """
  use PgQueue.QueueCase, async: false

  import PgQueue.Testing, only: [with_testing_mode: 2]

  alias PgQueue.CompositionTest.{Log, LoopWorker, WorkflowWorker}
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

  test "an agent loop: tools routes back to the agent until it answers", %{run_id: run_id} do
    manual(fn ->
      workflow =
        flow()
        |> Workflow.add(
          :agent,
          loop(run_id, "agent", %{"times" => 2, "goto" => "tools", "then" => []})
        )
        |> Workflow.add(:tools, loop(run_id, "tools", %{"times" => 99, "goto" => "agent"}),
          deps: [:agent]
        )

      jobs = Workflow.insert(workflow)
      PgQueue.drain_queue(@queue)

      assert Log.events(run_id) == ~w(agent tools agent tools agent)

      # The state accumulated across iterations; the last answer skipped tools.
      assert Workflow.get_state(workflow)["trace"] == ~w(agent tools agent tools agent)

      assert %{state: :completed, nodes: %{"agent" => :completed, "tools" => :skipped}} =
               Workflow.status(workflow)

      assert Workflow.get_recorded(hd(jobs), :agent) == 3
      assert Workflow.remaining_loops(workflow) == 23
      assert Pgmq.list(@queue) == []
    end)
  end

  test "a job can loop back to itself", %{run_id: run_id} do
    manual(fn ->
      workflow =
        flow()
        |> Workflow.add(:poll, loop(run_id, "poll", %{"times" => 3, "goto" => "poll"}))
        |> Workflow.add(:after, loop(run_id, "after"), deps: [:poll])

      Workflow.insert(workflow)
      PgQueue.drain_queue(@queue)

      assert Log.events(run_id) == ~w(poll poll poll poll after)
      assert %{state: :completed} = Workflow.status(workflow)
    end)
  end

  test "looping back to an ancestor re-runs everything in between", %{run_id: run_id} do
    manual(fn ->
      workflow =
        flow()
        |> Workflow.add(:a, loop(run_id, "a"))
        |> Workflow.add(:b, loop(run_id, "b"), deps: [:a])
        |> Workflow.add(:side, loop(run_id, "side"), deps: [:a])
        |> Workflow.add(:c, loop(run_id, "c", %{"times" => 1, "goto" => "a"}), deps: [:b])

      jobs = Workflow.insert(workflow)
      PgQueue.drain_queue(@queue)

      events = Log.events(run_id)
      assert Enum.frequencies(events) == %{"a" => 2, "b" => 2, "side" => 2, "c" => 2}
      assert List.last(events) == "c"
      assert %{state: :completed} = Workflow.status(workflow)
      assert Workflow.get_recorded(hd(jobs), :b) == 2
    end)
  end

  test "an in-flight run of the previous iteration cannot settle into the next one", %{
    run_id: run_id
  } do
    manual(fn ->
      Process.register(self(), :cycle_probe)

      workflow =
        flow()
        |> Workflow.add(:x, loop(run_id, "x"))
        |> Workflow.add(:y, loop(run_id, "y", %{"times" => 1, "goto" => "x"}), deps: [:x])
        |> Workflow.add(:z, loop(run_id, "z", %{"block" => true}), deps: [:x])

      jobs = Workflow.insert(workflow)

      [x_message] = Pgmq.read(@queue, 60, 10)
      PgQueue.execute(@queue, x_message)

      # y and z are both runnable; z starts and blocks mid-run.
      messages = Pgmq.read(@queue, 60, 10)
      z_message = Enum.find(messages, &(&1.message["meta"]["name"] == "z"))
      y_message = Enum.find(messages, &(&1.message["meta"]["name"] == "y"))
      stale = Task.async(fn -> PgQueue.execute(@queue, z_message) end)
      assert_receive {:blocked, z_pid}
      Process.unregister(:cycle_probe)

      # y loops back to x while z is still running: z is rewound too.
      PgQueue.execute(@queue, y_message)
      send(z_pid, :go)
      Task.await(stale)

      # z's stale completion wrote nothing and settled nothing...
      assert view(jobs, "z").state == "pending"
      refute "z" in Workflow.get_state(workflow)["trace"]

      # ...while the next iteration runs z afresh.
      PgQueue.drain_queue(@queue)

      assert %{state: :completed} = Workflow.status(workflow)

      assert Enum.frequencies(Workflow.get_state(workflow)["trace"]) == %{
               "x" => 2,
               "y" => 2,
               "z" => 1
             }

      assert Enum.frequencies(Log.events(run_id))["z"] == 2
    end)
  end

  test "sent jobs are dropped with their sender and sent again", %{run_id: run_id} do
    manual(fn ->
      children = [%{"label" => "c0"}, %{"label" => "c1"}]

      workflow =
        flow()
        |> Workflow.add(:plan, loop(run_id, "plan", %{"send" => children}))
        |> Workflow.add(:join, loop(run_id, "join", %{"times" => 1, "goto" => "plan"}),
          deps: [:plan]
        )

      jobs = Workflow.insert(workflow)
      PgQueue.drain_queue(@queue)

      assert Enum.frequencies(Log.events(run_id)) == %{
               "plan" => 2,
               "c0" => 2,
               "c1" => 2,
               "join" => 2
             }

      assert %{state: :completed, nodes: nodes} = Workflow.status(workflow)
      assert Map.keys(nodes) |> Enum.sort() == ["join", "plan", "plan/0", "plan/1"]
      # The fan-in waits on the latest sends exactly once.
      assert view(jobs, "join").deps == ["plan", "plan/0", "plan/1"]
    end)
  end

  test "the recursion limit fails the loop target; retry_failed resumes with a higher one", %{
    run_id: run_id
  } do
    manual(fn ->
      workflow =
        flow(recursion_limit: 2)
        |> Workflow.add(
          :agent,
          loop(run_id, "agent", %{"times" => 4, "goto" => "tools", "then" => []})
        )
        |> Workflow.add(:tools, loop(run_id, "tools", %{"times" => 99, "goto" => "agent"}),
          deps: [:agent]
        )

      jobs = Workflow.insert(workflow)
      PgQueue.drain_queue(@queue)

      # Two loops allowed; the third loop-back fails its target.
      assert Log.events(run_id) == ~w(agent tools agent tools agent tools)

      assert %{state: :failed, nodes: %{"agent" => :discarded, "tools" => :cancelled}} =
               Workflow.status(workflow)

      assert view(jobs, "agent").error["reason"] =~ "recursion limit of 2"
      assert Workflow.remaining_loops(workflow) == 0

      assert Workflow.retry_failed(workflow, recursion_limit: 5) == 2
      PgQueue.drain_queue(@queue)

      assert %{state: :completed, nodes: %{"agent" => :completed, "tools" => :skipped}} =
               Workflow.status(workflow)

      assert Enum.frequencies(Log.events(run_id)) == %{"agent" => 5, "tools" => 4}
      assert Workflow.remaining_loops(workflow) == 2
    end)
  end

  test "a job cannot route forward and loop back at once", %{run_id: run_id} do
    manual(fn ->
      workflow =
        flow()
        |> Workflow.add(:a, runner(run_id, "a"))
        |> Workflow.add(:b, runner(run_id, "b", %{"goto" => ["c", "a"]}, max_attempts: 1),
          deps: [:a]
        )
        |> Workflow.add(:c, runner(run_id, "c"), deps: [:b])

      jobs = Workflow.insert(workflow)
      PgQueue.drain_queue(@queue)

      assert %{nodes: %{"b" => :discarded}} = Workflow.status(workflow)
      assert view(jobs, "b").error["reason"] =~ "forward and loop back"
    end)
  end

  test "a job cannot send jobs while looping back", %{run_id: run_id} do
    manual(fn ->
      workflow =
        flow()
        |> Workflow.add(:a, runner(run_id, "a"))
        |> Workflow.add(
          :b,
          runner(run_id, "b", %{"goto" => "a", "send" => [%{"label" => "x"}]}, max_attempts: 1),
          deps: [:a]
        )

      jobs = Workflow.insert(workflow)
      PgQueue.drain_queue(@queue)

      assert %{nodes: %{"b" => :discarded}} = Workflow.status(workflow)
      assert view(jobs, "b").error["reason"] =~ "cannot send jobs while looping back"
    end)
  end

  test "retry_failed/2 rebuilds a job from its stored payload once its archive is pruned", %{
    run_id: run_id
  } do
    manual(fn ->
      workflow =
        flow()
        |> Workflow.add(
          :x,
          LoopWorker.new(%{"run_id" => run_id, "label" => "x", "require" => "ready"},
            max_attempts: 1
          )
        )

      Workflow.insert(workflow)
      PgQueue.drain_queue(@queue)
      assert %{state: :failed} = Workflow.status(workflow)

      # The archive is pruned; the cause is fixed; the retry runs afresh from
      # the payload stored with the job.
      TestRepo.query!("DELETE FROM pgmq.#{Pgmq.archive_table(@queue)}")
      {:ok, _state} = Workflow.update_state(workflow, %{ready: true})

      assert Workflow.retry_failed(workflow) == 1
      PgQueue.drain_queue(@queue)

      assert %{state: :completed} = Workflow.status(workflow)
      assert Log.events(run_id) == ["x", "x"]
    end)
  end

  test "remaining_loops/1 is nil for an unknown workflow" do
    assert Workflow.remaining_loops("wf-missing-#{System.unique_integer()}") == nil
  end

  # --- helpers ------------------------------------------------------------

  defp flow(opts \\ []) do
    Workflow.new(Keyword.merge([reducers: [runs: :merge, trace: :append]], opts))
  end

  defp loop(run_id, label, extra \\ %{}) do
    LoopWorker.new(Map.merge(%{"run_id" => run_id, "label" => label}, extra))
  end

  defp runner(run_id, label, extra \\ %{}, opts \\ []) do
    WorkflowWorker.new(Map.merge(%{"run_id" => run_id, "label" => label}, extra), opts)
  end

  defp manual(fun), do: with_testing_mode(:manual, fun)

  defp view(jobs, name) do
    jobs
    |> hd()
    |> Workflow.all_jobs()
    |> Enum.find(&(&1.name == name))
  end
end

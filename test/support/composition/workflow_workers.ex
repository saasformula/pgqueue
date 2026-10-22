# Workflow workers shared by the workflow test files. They live in
# test/support (compiled for :test) rather than in one test file, so every
# test file can run on its own.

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

defmodule PgQueue.CompositionTest.PlainWorker do
  @moduledoc false
  use PgQueue.Worker, queue: :composition_test

  @impl PgQueue.Worker
  def perform(_job), do: :ok
end

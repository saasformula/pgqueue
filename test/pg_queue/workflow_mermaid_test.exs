defmodule PgQueue.CompositionTest.MermaidRoutes do
  @moduledoc false
  def pick(_value, _state), do: "left"
end

defmodule PgQueue.WorkflowMermaidTest do
  @moduledoc """
  Covers `to_mermaid/2` — LangGraph's `draw_mermaid()`: a built workflow's
  graph (start/end, sub-workflows as subgraphs, conditional edges,
  breakpoints) and an inserted workflow's live picture (states, the routes
  taken, sent jobs).
  """
  use PgQueue.QueueCase, async: false

  import PgQueue.Testing, only: [with_testing_mode: 2]

  alias PgQueue.CompositionTest.{Log, MermaidRoutes, WorkflowWorker}
  alias PgQueue.Pgmq
  alias PgQueue.Workflow

  @queue :composition_test

  setup do
    Pgmq.create(@queue)
    Log.setup()
    {:ok, run_id: System.unique_integer([:positive])}
  end

  test "renders a built workflow's graph" do
    inner =
      Workflow.new()
      |> Workflow.add(:fetch, job("fetch"))
      |> Workflow.add(:parse, job("parse"), deps: [:fetch])

    mermaid =
      Workflow.new()
      |> Workflow.add(:classify, job("classify"), route: &MermaidRoutes.pick/2)
      |> Workflow.add(:end, job("end"), deps: [:classify])
      |> Workflow.add_workflow(:ingest, inner, deps: [:classify])
      |> Workflow.add(:report, job("report"), deps: [:ingest, :end], interrupt_before: true)
      |> Workflow.to_mermaid()

    assert mermaid =~ ~r/\Aflowchart TD\n/
    assert mermaid =~ "  __start__ --> j_classify\n"
    # A router's edges are conditional.
    assert mermaid =~ "  j_classify -.-> j_end\n"
    assert mermaid =~ "  j_classify -.-> j_ingest_fetch\n"
    assert mermaid =~ "  j_ingest_parse --> j_report\n"
    assert mermaid =~ "  j_report --> __end__\n"
    # The sub-workflow is a subgraph with its local names; `end` is a safe id.
    assert mermaid =~ ~s(  subgraph g_ingest["ingest"]\n    j_ingest_fetch["fetch"]\n)
    assert mermaid =~ ~s(  j_end["end"]\n)
    assert mermaid =~ "  class j_report breakpoint\n"
  end

  test "renders an inserted workflow as it stands", %{run_id: run_id} do
    manual(fn ->
      workflow =
        Workflow.new()
        |> Workflow.add(
          :pick,
          job("pick", run_id, %{"goto" => "left", "send" => [%{"label" => "kid"}]})
        )
        |> Workflow.add(:left, job("left", run_id), deps: [:pick])
        |> Workflow.add(:right, job("right", run_id), deps: [:pick])

      jobs = Workflow.insert(workflow)
      PgQueue.drain_queue(@queue)

      mermaid = Workflow.to_mermaid(workflow, live: true)

      # The route taken is thick, the one passed over dotted; the sent job
      # hangs off its sender.
      assert mermaid =~ "  j_pick ==> j_left\n"
      assert mermaid =~ "  j_pick -.-> j_right\n"
      assert mermaid =~ "  j_pick -->|send| j_pick_0\n"
      assert mermaid =~ "  class j_left,j_pick,j_pick_0 completed\n"
      assert mermaid =~ "  class j_right skipped\n"

      # Any member job or the id renders the same live picture.
      assert Workflow.to_mermaid(hd(jobs)) == mermaid
      assert Workflow.to_mermaid(workflow.id) == mermaid
    end)
  end

  test "colors pending and failed jobs", %{run_id: run_id} do
    manual(fn ->
      workflow =
        Workflow.new()
        |> Workflow.add(
          :root,
          WorkflowWorker.new(%{"run_id" => run_id, "label" => "root", "outcome" => "cancel"})
        )
        |> Workflow.add(:dep, job("dep", run_id), deps: [:root])
        |> Workflow.add(:other, job("other", run_id, %{}, schedule_in: 3600))

      Workflow.insert(workflow)
      PgQueue.drain_queue(@queue)

      mermaid = Workflow.to_mermaid(workflow.id)
      assert mermaid =~ "  class j_other pending\n"
      assert mermaid =~ "  class j_dep,j_root cancelled\n"
    end)
  end

  test "returns nil for an unknown workflow" do
    assert Workflow.to_mermaid("wf-missing-#{System.unique_integer()}") == nil
  end

  # --- helpers ------------------------------------------------------------

  defp job(label, run_id \\ 0, extra \\ %{}, opts \\ []) do
    WorkflowWorker.new(Map.merge(%{"run_id" => run_id, "label" => label}, extra), opts)
  end

  defp manual(fun), do: with_testing_mode(:manual, fun)
end

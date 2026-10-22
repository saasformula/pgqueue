defmodule PgQueue.CompositionTest.ShapedBackoffWorker do
  @moduledoc false
  use PgQueue.Worker,
    queue: :composition_test,
    backoff: [initial: 2, factor: 3, max: 10, jitter: false]

  @impl true
  def perform(_job), do: {:error, :nope}
end

defmodule PgQueue.CompositionTest.CustomBackoffWorker do
  @moduledoc false
  use PgQueue.Worker, queue: :composition_test

  @impl true
  def perform(_job), do: {:error, :nope}

  @impl true
  def backoff(%PgQueue.Job{attempt: attempt}), do: attempt * 100
end

defmodule PgQueue.CompositionTest.SlowWorker do
  @moduledoc false
  use PgQueue.Worker, queue: :composition_test, timeout: 50

  # Sleeps args "sleep" ms; with "spawn", first enqueues a PlainWorker job.
  @impl true
  def perform(%PgQueue.Job{args: args}) do
    if args["spawn"], do: PgQueue.insert(PgQueue.CompositionTest.PlainWorker.new(%{}))
    Process.sleep(args["sleep"] || 1_000)
    :ok
  end
end

defmodule PgQueue.CompositionTest.ChargeWorker do
  @moduledoc false
  use PgQueue.Workflow, queue: :composition_test, timeout: 200

  alias PgQueue.CompositionTest.Log

  # Fails per args "outcome" ("error", "raise", "discard", "slow"), else
  # charges and routes to :ship. handle_error/2 answers per args "handle":
  # "compensate" routes to :refund with the reason, "decline" lets the failure
  # stand, "raise" raises.
  @impl PgQueue.Workflow
  def process(%PgQueue.Job{args: args}) do
    Log.append(args["run_id"], args["label"])

    case args["outcome"] do
      "error" -> {:error, :card_declined}
      "raise" -> raise "gateway down"
      "discard" -> {:discard, :fraud}
      "slow" -> Process.sleep(5_000)
      _ok -> {:ok, :charged, goto: :ship}
    end
  end

  @impl PgQueue.Workflow
  def handle_error(%PgQueue.Job{args: args}, reason) do
    Log.append(args["run_id"], "handled:" <> inspect(reason))

    case args["handle"] do
      "compensate" ->
        {:ok, :compensated, goto: :refund, update: %{"refund_for" => inspect(reason)}}

      "decline" ->
        :error

      "raise" ->
        raise "handler broke"
    end
  end
end

defmodule PgQueue.FaultToleranceTest do
  @moduledoc """
  Covers fault tolerance — LangGraph's `RetryPolicy`, node timeouts and node
  error handlers: per-worker backoff (`:backoff` / `backoff/1`), per-attempt
  `timeout:`, a workflow job's `handle_error/2` turning its final failure into
  a handled completion that routes to compensation, and the queue settling a
  workflow job whose last attempt never settled its graph itself.
  """
  use PgQueue.QueueCase, async: false

  import PgQueue.Testing, only: [with_testing_mode: 2]

  alias PgQueue.CompositionTest.{
    ChargeWorker,
    CustomBackoffWorker,
    Log,
    ShapedBackoffWorker,
    SlowWorker,
    WorkflowWorker
  }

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

  describe "backoff" do
    test "the :backoff option shapes the retry delay" do
      assert Enum.map(
               1..4,
               &PgQueue.Worker.backoff_seconds(&1, initial: 2, factor: 3, max: 10, jitter: false)
             ) ==
               [2, 6, 10, 10]

      # The default keeps the previous shape: 5s doubling to 300s, plus jitter.
      assert PgQueue.Worker.backoff_seconds(1) in 6..10
      assert PgQueue.Worker.backoff_seconds(20) in 301..305
    end

    test "a failed attempt is retried after the worker's backoff" do
      manual(fn ->
        assert_retried_in(ShapedBackoffWorker, 2, 6)
        assert_retried_in(CustomBackoffWorker, 3, 300)
      end)
    end
  end

  describe "timeout" do
    test "an attempt running past its timeout is killed and fails" do
      job = %{SlowWorker.new(%{"sleep" => 2_000}) | attempt: 1}

      {micros, outcome} = :timer.tc(fn -> PgQueue.run_job(job) end)

      assert outcome == {:error, {:timeout, 50}}
      assert micros < 1_000_000

      assert PgQueue.run_job(%{SlowWorker.new(%{"sleep" => 0}) | attempt: 1}) == {:ok, :ok}
    end

    test "the testing mode travels into the timed attempt" do
      manual(fn ->
        PgQueue.run_job(%{SlowWorker.new(%{"sleep" => 0, "spawn" => true}) | attempt: 1})

        # Under :manual the spawned job was enqueued, not run inline.
        assert [%{worker: PgQueue.CompositionTest.PlainWorker}] =
                 PgQueue.Testing.all_enqueued(@queue)
      end)
    end

    test "a workflow job timing out on its last attempt still settles its graph", %{
      run_id: run_id
    } do
      manual(fn ->
        workflow =
          Workflow.new()
          |> Workflow.add(:charge, charge(run_id, %{"outcome" => "slow"}, max_attempts: 1))
          |> Workflow.add(:ship, runner(run_id, "ship"), deps: [:charge])

        Workflow.insert(workflow)
        PgQueue.drain_queue(@queue)

        assert %{state: :failed, nodes: %{"charge" => :discarded, "ship" => :cancelled}} =
                 Workflow.status(workflow)
      end)
    end

    test "a final attempt whose task died settles the graph through the queue", %{
      run_id: run_id
    } do
      manual(fn ->
        workflow =
          Workflow.new()
          |> Workflow.add(:charge, charge(run_id, %{}, max_attempts: 1))
          |> Workflow.add(:ship, runner(run_id, "ship"), deps: [:charge])

        Workflow.insert(workflow)
        [message] = Pgmq.read(@queue, 60, 1)
        job = PgQueue.decode(@queue, message)

        # What the producer applies for a task killed before it acked.
        assert PgQueue.apply_result(@queue, job, {:error, {:down, :killed}}) == :discarded

        assert %{state: :failed, nodes: %{"charge" => :discarded}} = Workflow.status(workflow)
      end)
    end
  end

  describe "handle_error/2" do
    test "a handled final failure completes and routes to compensation", %{run_id: run_id} do
      manual(fn ->
        workflow = saga(run_id, %{"outcome" => "error", "handle" => "compensate"})
        jobs = Workflow.insert(workflow)
        PgQueue.drain_queue(@queue)

        assert %{
                 state: :completed,
                 nodes: %{"charge" => :completed, "refund" => :completed, "ship" => :skipped}
               } = Workflow.status(workflow)

        charge = Enum.find(Workflow.all_jobs(hd(jobs)), &(&1.name == "charge"))
        assert charge.recorded == :compensated
        assert charge.error["reason"] =~ "card_declined"
        assert Workflow.get_state(workflow)["refund_for"] =~ "card_declined"

        # Handled exactly once.
        assert Enum.count(Log.events(run_id), &String.starts_with?(&1, "handled:")) == 1
      end)
    end

    test "it handles discards, crashes and timeouts too", %{run_id: run_id} do
      manual(fn ->
        for outcome <- ~w(discard raise slow) do
          workflow = saga(run_id, %{"outcome" => outcome, "handle" => "compensate"})
          Workflow.insert(workflow)
          PgQueue.drain_queue(@queue)

          assert %{state: :completed, nodes: %{"refund" => :completed}} =
                   Workflow.status(workflow),
                 outcome
        end
      end)
    end

    test "a handler that declines or raises lets the failure stand", %{run_id: run_id} do
      manual(fn ->
        for handle <- ~w(decline raise) do
          workflow = saga(run_id, %{"outcome" => "error", "handle" => handle})
          Workflow.insert(workflow)
          PgQueue.drain_queue(@queue)

          assert %{state: :failed, nodes: %{"charge" => :discarded, "refund" => :cancelled}} =
                   Workflow.status(workflow),
                 handle
        end
      end)
    end

    test "attempts that will be retried are not handled", %{run_id: run_id} do
      manual(fn ->
        workflow =
          Workflow.add(
            Workflow.new(),
            :charge,
            charge(run_id, %{"outcome" => "error", "handle" => "compensate"}, max_attempts: 3)
          )

        Workflow.insert(workflow)
        PgQueue.drain_queue(@queue)

        assert %{state: :running} = Workflow.status(workflow)
        refute Enum.any?(Log.events(run_id), &String.starts_with?(&1, "handled:"))
      end)
    end
  end

  # --- helpers ------------------------------------------------------------

  # charge → ship on success; refund only when the failure handler routes to it.
  defp saga(run_id, extra) do
    Workflow.new()
    |> Workflow.add(:charge, charge(run_id, extra, max_attempts: 1))
    |> Workflow.add(:ship, runner(run_id, "ship"), deps: [:charge])
    |> Workflow.add(:refund, runner(run_id, "refund"), deps: [:charge])
  end

  defp charge(run_id, extra, opts) do
    ChargeWorker.new(Map.merge(%{"run_id" => run_id, "label" => "charge"}, extra), opts)
  end

  defp runner(run_id, label), do: WorkflowWorker.new(%{"run_id" => run_id, "label" => label})

  # Claims `worker`'s job as attempt `attempt`, fails it, and checks the retry
  # landed `seconds` out.
  defp assert_retried_in(worker, attempt, seconds) do
    {:ok, job} = PgQueue.insert(worker.new(%{}, max_attempts: 10))
    [_claimed] = Pgmq.read(@queue, 60, 1)

    assert PgQueue.apply_result(@queue, %{job | attempt: attempt}, {:error, :nope}) == :retried

    message = Enum.find(Pgmq.list(@queue), &(&1.msg_id == job.id))
    assert_in_delta DateTime.diff(message.vt, DateTime.utc_now()), seconds, 1
    Pgmq.delete(@queue, job.id)
  end

  defp manual(fun), do: with_testing_mode(:manual, fun)
end

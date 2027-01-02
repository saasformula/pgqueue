defmodule PgQueue.ExtensionTest.Recorder do
  @moduledoc false
  @behaviour PgQueue.Extension

  # Reports every hook call to the process registered as :extension_probe.

  @impl true
  def child_specs(config) do
    [Supervisor.child_spec({Agent, fn -> config[:extension_marker] end}, id: __MODULE__)]
  end

  @impl true
  def notify_channels, do: ["extension_test_channel"]

  @impl true
  def handle_notification(channel, "boom"), do: raise("broken handler on #{channel}")
  def handle_notification(channel, payload), do: report({:notification, channel, payload})

  @impl true
  def prune(max_age) do
    report({:prune, max_age})
    3
  end

  defp report(event), do: send(:extension_probe, event)
end

defmodule PgQueue.ExtensionTest.BrokenPruner do
  @moduledoc false
  def prune(_max_age), do: raise("broken prune")
end

defmodule PgQueue.ExtensionTest.HooksWorker do
  @moduledoc false
  use PgQueue.Worker, queue: :extension_test

  @impl true
  def perform(_job), do: {:error, :nope}

  @impl true
  def on_discard(%PgQueue.Job{args: args} = job, reason) do
    if args["raise"], do: raise("hook failed")
    send(:extension_probe, {:discarded, job.id, reason})
  end

  @impl true
  def on_cancel(%PgQueue.Job{args: args} = job, reason) do
    if args["raise"], do: raise("hook failed")
    send(:extension_probe, {:cancelled, job.id, reason})
  end
end

defmodule PgQueue.ExtensionTest.ShapedBackoffWorker do
  @moduledoc false
  use PgQueue.Worker,
    queue: :extension_test,
    backoff: [initial: 2, factor: 3, max: 10, jitter: false]

  @impl true
  def perform(_job), do: {:error, :nope}
end

defmodule PgQueue.ExtensionTest.CustomBackoffWorker do
  @moduledoc false
  use PgQueue.Worker, queue: :extension_test

  @impl true
  def perform(_job), do: {:error, :nope}

  @impl true
  def backoff(%PgQueue.Job{attempt: attempt}), do: attempt * 100
end

defmodule PgQueue.ExtensionTest.SlowWorker do
  @moduledoc false
  use PgQueue.Worker, queue: :extension_test, timeout: 50

  # Sleeps args "sleep" ms; with "spawn", first enqueues another job.
  @impl true
  def perform(%PgQueue.Job{args: args}) do
    if args["spawn"], do: PgQueue.insert(PgQueue.ExtensionTest.CustomBackoffWorker.new(%{}))
    Process.sleep(args["sleep"] || 1_000)
    :ok
  end
end

defmodule PgQueue.ExtensionTest do
  @moduledoc """
  Covers the hooks libraries plug into the queue with: `PgQueue.Extension`
  (children, notifier channels, pruning) and the worker callbacks
  `on_cancel/2`, `on_discard/2`, `backoff/1` and `timeout/1`.
  """
  use PgQueue.QueueCase, async: false

  import PgQueue.Testing, only: [with_testing_mode: 2]

  alias PgQueue.ExtensionTest.{
    BrokenPruner,
    CustomBackoffWorker,
    HooksWorker,
    Recorder,
    ShapedBackoffWorker,
    SlowWorker
  }

  alias PgQueue.Pgmq

  @moduletag :capture_log

  @queue :extension_test

  setup do
    Pgmq.create(@queue)
    Process.register(self(), :extension_probe)
    :ok
  end

  describe "PgQueue.Extension" do
    test "child_specs/0 starts the configured extensions' children" do
      with_config([extensions: [Recorder], extension_marker: :hi, testing: nil], fn ->
        specs = PgQueue.child_specs()
        assert Enum.any?(specs, &match?(%{id: Recorder}, &1))

        # ...ahead of the producers and the notifier.
        {before, _after} = Enum.split_while(specs, &(not match?(%{id: Recorder}, &1)))
        refute Enum.any?(before, &match?({PgQueue.Producer, _}, &1))
      end)
    end

    test "the notifier hands an extension the notifications on its channels" do
      notifier = start_supervised!({PgQueue.Notifier, queues: [], extensions: [Recorder]})

      send(notifier, {:notification, self(), make_ref(), "extension_test_channel", "hello"})
      assert_receive {:notification, "extension_test_channel", "hello"}

      # A raising handler is logged; the notifier keeps going.
      send(notifier, {:notification, self(), make_ref(), "extension_test_channel", "boom"})
      send(notifier, {:notification, self(), make_ref(), "extension_test_channel", "again"})
      assert_receive {:notification, "extension_test_channel", "again"}
      assert Process.alive?(notifier)
    end

    test "the pruner runs each extension's prune/1, surviving a broken one" do
      {:ok, pruner} =
        PgQueue.Pruner.start_link(
          queues: [],
          max_age: 42,
          interval: :timer.hours(1),
          extensions: [BrokenPruner, Recorder]
        )

      send(pruner, :prune)
      assert_receive {:prune, 42}
      assert Process.alive?(pruner)
      GenServer.stop(pruner)
    end
  end

  describe "on_discard/2" do
    test "runs when the queue gives up on a job, before its message is archived" do
      manual(fn ->
        job = claimed(HooksWorker, %{}, attempt: 3)

        assert PgQueue.apply_result(@queue, job, {:error, :nope}) == :discarded
        assert_receive {:discarded, id, :nope} when id == job.id

        assert %{status: "discarded", metadata: metadata} =
                 Enum.find(Pgmq.archived(@queue), &(&1.msg_id == job.id))

        assert metadata == %{"reason" => ":nope"}
      end)
    end

    test "a failing hook leaves the message claimed for redelivery" do
      manual(fn ->
        job = claimed(HooksWorker, %{"raise" => true}, attempt: 3)

        assert_raise RuntimeError, ~r/hook failed/, fn ->
          PgQueue.apply_result(@queue, job, {:error, :nope})
        end

        assert Pgmq.archived(@queue) == []
        assert [%{msg_id: id}] = Pgmq.list(@queue)
        assert id == job.id
      end)
    end

    test "is not called for retries, or for a job that cancels itself" do
      manual(fn ->
        retried = claimed(HooksWorker, %{}, attempt: 1)
        assert PgQueue.apply_result(@queue, retried, {:error, :nope}) == :retried

        cancelled = claimed(HooksWorker, %{}, attempt: 1)
        assert PgQueue.apply_result(@queue, cancelled, {:cancel, :mine}) == :cancelled

        refute_receive {:discarded, _, _}
      end)
    end
  end

  describe "on_cancel/2" do
    test "runs when a job cancels itself, before its message is archived" do
      manual(fn ->
        job = claimed(HooksWorker, %{}, attempt: 1)

        assert PgQueue.apply_result(@queue, job, {:cancel, :mine}) == :cancelled
        assert_receive {:cancelled, id, :mine} when id == job.id

        assert %{status: "cancelled", metadata: %{"reason" => ":mine"}} =
                 Enum.find(Pgmq.archived(@queue), &(&1.msg_id == job.id))
      end)
    end

    test "a failing hook leaves the message claimed for redelivery" do
      manual(fn ->
        job = claimed(HooksWorker, %{"raise" => true}, attempt: 1)

        assert_raise RuntimeError, ~r/hook failed/, fn ->
          PgQueue.apply_result(@queue, job, {:cancel, :mine})
        end

        assert Pgmq.archived(@queue) == []
        assert [%{msg_id: id}] = Pgmq.list(@queue)
        assert id == job.id
      end)
    end

    test "is not called for a job out of attempts" do
      manual(fn ->
        job = claimed(HooksWorker, %{}, attempt: 3)
        assert PgQueue.apply_result(@queue, job, {:error, :nope}) == :discarded
        refute_receive {:cancelled, _, _}
      end)
    end
  end

  describe "backoff/1" do
    test "the :backoff option shapes the retry delay" do
      assert Enum.map(
               1..4,
               &PgQueue.Worker.backoff_seconds(&1, initial: 2, factor: 3, max: 10, jitter: false)
             ) == [2, 6, 10, 10]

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

  describe "timeout/1" do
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
        assert [%{worker: CustomBackoffWorker}] = PgQueue.Testing.all_enqueued(@queue)
      end)
    end
  end

  # --- helpers ------------------------------------------------------------

  defp claimed(worker, args, attempt: attempt) do
    {:ok, job} = PgQueue.insert(worker.new(args, max_attempts: 3))
    [_claimed] = Pgmq.read(@queue, 60, 1)
    %{job | attempt: attempt}
  end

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

  defp with_config(overrides, fun) do
    previous = Application.get_env(:pgqueue, PgQueue, [])
    Application.put_env(:pgqueue, PgQueue, Keyword.merge(previous, overrides))

    try do
      fun.()
    after
      Application.put_env(:pgqueue, PgQueue, previous)
    end
  end

  defp manual(fun), do: with_testing_mode(:manual, fun)
end

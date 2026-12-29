defmodule PgQueue.PoisonMessageTest.EchoWorker do
  @moduledoc false
  use PgQueue.Worker, queue: :poison_messages, max_attempts: 1

  @impl true
  def perform(%PgQueue.Job{args: %{"label" => label}}) do
    send(:pg_queue_poison_message_test, {:ran, label})
    :ok
  end
end

defmodule PgQueue.PoisonMessageTest do
  @moduledoc """
  Covers the poison-message hardening: a queued message whose worker module no
  longer exists (renamed/removed worker, or a rolling deploy where only newer
  nodes know it) fails through the ordinary retry/discard path, and a message
  that cannot decode at all is archived `discarded` at claim time. Before,
  both raised inside `PgQueue.Producer`'s dispatch: the producer crash-looped
  on every claim of the same message, orphaning every in-flight job's result
  each time.
  """
  use PgQueue.QueueCase, async: false

  @moduletag :capture_log

  import PgQueue.Testing, only: [with_testing_mode: 2]

  alias PgQueue.PoisonMessageTest.EchoWorker
  alias PgQueue.Pgmq
  alias PgQueue.Producer

  @queue :poison_messages

  # Never defined anywhere, so the atom does not exist — exactly what a
  # claimed message looks like after its worker module was renamed away.
  @unknown_worker "Elixir.PgQueue.PoisonMessageTest.NoSuchWorker"

  setup do
    Pgmq.create(@queue)
    :ok
  end

  describe "a message whose worker module does not exist" do
    test "fails and retries like any failing job, then discards" do
      {:ok, _id} =
        Pgmq.send(@queue, %{"worker" => @unknown_worker, "args" => %{}, "max_attempts" => 2})

      assert %{retried: 1} = PgQueue.drain_queue(@queue)

      # The retry backoff has not elapsed; wake the message for its last attempt.
      Pgmq.make_all_visible(@queue)
      assert %{discarded: 1} = PgQueue.drain_queue(@queue)

      assert [%{status: "discarded", metadata: %{"reason" => reason}}] = Pgmq.archived(@queue)
      assert reason =~ "unknown_worker"
      assert reason =~ @unknown_worker
    end
  end

  describe "a message that does not decode into a job" do
    test "is archived discarded instead of raising in the claimer" do
      {:ok, _id} = Pgmq.send(@queue, %{"not" => "a job"})

      assert %{discarded: 1} = PgQueue.drain_queue(@queue)

      assert [%{status: "discarded", metadata: %{"reason" => reason}}] = Pgmq.archived(@queue)
      assert reason =~ "undecodable"
    end
  end

  describe "a live producer" do
    test "discards poison messages and keeps processing the jobs behind them" do
      Process.register(self(), :pg_queue_poison_message_test)

      start_supervised!({Task.Supervisor, name: PgQueue.TaskSupervisor})
      start_supervised!({Registry, keys: :unique, name: PgQueue.Registry})

      # Everything is enqueued before the producer boots, so its claim order
      # is the insert order: the two poison messages sit in front of the good
      # jobs, where crashing on them would have stalled the queue.
      {:ok, unknown_id} =
        Pgmq.send(@queue, %{"worker" => @unknown_worker, "args" => %{}, "max_attempts" => 1})

      {:ok, malformed_id} = Pgmq.send(@queue, %{"not" => "a job"})

      {good_id, _trailer_id} =
        with_testing_mode(:manual, fn ->
          {:ok, good} = PgQueue.insert(EchoWorker.new(%{label: "good"}))
          {:ok, trailer} = PgQueue.insert(EchoWorker.new(%{label: "trailer"}))
          {good.id, trailer.id}
        end)

      # One slot and no polling within the test window: progress past the
      # poison messages can only come from dispatch itself (the discard
      # re-claim and the completion top-up), which is exactly the behavior
      # under test.
      producer =
        start_supervised!(
          {Producer, queue: @queue, concurrency: 1, poll_interval: 60_000, job_timeout: 60}
        )

      assert_receive {:ran, "good"}, 5_000
      assert_receive {:ran, "trailer"}, 5_000

      # The trailer job was claimed only after the good job's outcome was
      # applied, so by now every earlier message is archived.
      archived = Map.new(Pgmq.archived(@queue), &{&1.msg_id, &1})

      assert %{status: "discarded", metadata: %{"reason" => unknown_reason}} =
               archived[unknown_id]

      assert unknown_reason =~ "unknown_worker"

      assert %{status: "discarded", metadata: %{"reason" => malformed_reason}} =
               archived[malformed_id]

      assert malformed_reason =~ "undecodable"

      assert %{status: "completed"} = archived[good_id]

      # The trailer acknowledged before the test ends: shutting the producer
      # down kills a job still running, and one killed holding the sandbox's
      # connection takes it down.
      assert wait_until(fn -> :sys.get_state(producer).running == %{} end)
    end
  end

  defp wait_until(fun, attempts \\ 100) do
    cond do
      fun.() -> true
      attempts == 0 -> false
      true -> Process.sleep(20) && wait_until(fun, attempts - 1)
    end
  end
end

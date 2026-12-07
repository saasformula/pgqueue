defmodule PgQueue.TaskSideAckTest.BlockingWorker do
  @moduledoc false
  use PgQueue.Worker, queue: :task_side_acks, max_attempts: 2

  @impl true
  def perform(%PgQueue.Job{}) do
    send(:pg_queue_task_side_ack_test, {:running, self()})

    receive do
      :continue -> :ok
    end
  end
end

defmodule PgQueue.TaskSideAckTest.EchoWorker do
  @moduledoc false
  use PgQueue.Worker, queue: :task_side_acks, max_attempts: 1

  @impl true
  def perform(%PgQueue.Job{}) do
    send(:pg_queue_task_side_ack_test, :ran)
    :ok
  end
end

defmodule PgQueue.TaskSideAckTest do
  @moduledoc """
  Covers task-side acknowledgement: a claimed job runs AND applies its own
  outcome inside its task (`PgQueue.execute_claimed/2`), so the ack no longer
  depends on the producer being alive when the job finishes. Three rules are
  conserved from the producer-mediated design:

    1. the producer's completion report is capacity bookkeeping only — it
       never applies an outcome a second time;
    2. its `:DOWN` fallback still applies a retryable `{:error, _}` for a
       task killed before acking (and is safe to double-apply in the sliver
       where the kill lands between the ack and the reply, because every ack
       is idempotent and first-write-wins);
    3. an ack that fails after the worker ran is swallowed, leaving the
       message to visibility-timeout redelivery — a crash instead would reach
       the producer as `:DOWN` and could mislabel a successful final attempt
       as `discarded`.
  """
  use PgQueue.QueueCase, async: false

  @moduletag :capture_log

  import PgQueue.Testing, only: [with_testing_mode: 2]

  alias PgQueue.Pgmq
  alias PgQueue.Producer
  alias PgQueue.TaskSideAckTest.BlockingWorker
  alias PgQueue.TaskSideAckTest.EchoWorker

  @queue :task_side_acks

  setup do
    Pgmq.create(@queue)
    Process.register(self(), :pg_queue_task_side_ack_test)
    :ok
  end

  describe "a job that finishes while its producer is down" do
    test "is still acknowledged, by its own task" do
      start_supervised!({Task.Supervisor, name: PgQueue.TaskSupervisor})
      start_supervised!({Registry, keys: :unique, name: PgQueue.Registry})

      {:ok, %{id: msg_id}} =
        with_testing_mode(:manual, fn -> PgQueue.insert(BlockingWorker.new(%{})) end)

      producer =
        start_supervised!(
          {Producer, queue: @queue, concurrency: 1, poll_interval: 60_000, job_timeout_secs: 60}
        )

      assert_receive {:running, task_pid}, 5_000

      # The producer dies mid-run. The task is not linked to it and keeps
      # running; the restarted producer claims nothing, since the message
      # stays invisible for the rest of its visibility timeout.
      Process.exit(producer, :kill)

      task_ref = Process.monitor(task_pid)
      send(task_pid, :continue)
      assert_receive {:DOWN, ^task_ref, :process, ^task_pid, :normal}, 5_000

      # The task applied its own outcome: archived completed, queue empty —
      # nothing left for the visibility timeout to re-run. Under
      # producer-mediated acks, the completion report went to the dead
      # producer and the finished job ran again after vt.
      assert [%{msg_id: ^msg_id, status: "completed"}] = Pgmq.archived(@queue)
      assert Pgmq.list(@queue) == []
    end
  end

  describe "a task killed before it acknowledges" do
    test "is applied as a retryable error by the producer's :DOWN fallback" do
      start_supervised!({Task.Supervisor, name: PgQueue.TaskSupervisor})
      start_supervised!({Registry, keys: :unique, name: PgQueue.Registry})

      {:ok, %{id: msg_id}} =
        with_testing_mode(:manual, fn -> PgQueue.insert(BlockingWorker.new(%{})) end)

      producer =
        start_supervised!(
          {Producer, queue: @queue, concurrency: 1, poll_interval: 60_000, job_timeout_secs: 60}
        )

      assert_receive {:running, task_pid}, 5_000

      task_ref = Process.monitor(task_pid)
      Process.exit(task_pid, :kill)
      assert_receive {:DOWN, ^task_ref, :process, ^task_pid, :killed}, 5_000

      wait_until_idle(producer)

      # Applied as {:error, {:down, :killed}} — attempt 1 of 2, so the message
      # was rescheduled on the retry backoff (seconds), well inside the 60s
      # claim it would otherwise have had to wait out. Its one claim stays
      # counted, and nothing archived it.
      assert [%{msg_id: ^msg_id, read_ct: 1, vt: vt}] = Pgmq.list(@queue)
      assert Pgmq.archived(@queue) == []
      assert DateTime.diff(vt, DateTime.utc_now()) <= 15
    end
  end

  describe "re-applying after an ack (the killed-between-ack-and-reply sliver)" do
    test "cannot overwrite a completed archive, even at the final attempt" do
      {:ok, %{id: msg_id}} =
        with_testing_mode(:manual, fn -> PgQueue.insert(EchoWorker.new(%{})) end)

      [message] = Pgmq.read(@queue, 60, 1)
      {:ok, job} = PgQueue.safe_decode(@queue, message)

      assert :completed = PgQueue.apply_result(@queue, job, {:ok, :ok})

      # max_attempts is 1, so the fallback's error path tries to discard —
      # but the message is already archived and the stamp is
      # first-write-wins, so the recorded outcome stays truthful.
      assert :discarded = PgQueue.apply_result(@queue, job, {:error, {:down, :killed}})

      assert [%{msg_id: ^msg_id, status: "completed"}] = Pgmq.archived(@queue)
      assert Pgmq.list(@queue) == []
    end

    test "after a retry ack it only rewrites the backoff" do
      {:ok, %{id: msg_id}} =
        with_testing_mode(:manual, fn -> PgQueue.insert(BlockingWorker.new(%{})) end)

      [message] = Pgmq.read(@queue, 60, 1)
      {:ok, job} = PgQueue.safe_decode(@queue, message)

      assert :retried = PgQueue.apply_result(@queue, job, {:error, :boom})
      assert :retried = PgQueue.apply_result(@queue, job, {:error, {:down, :killed}})

      # Still exactly one queued message with its one claim counted: the
      # double-apply moved the retry by a few seconds, nothing else.
      assert [%{msg_id: ^msg_id, read_ct: 1}] = Pgmq.list(@queue)
      assert Pgmq.archived(@queue) == []
    end
  end

  describe "an ack that fails after a successful run" do
    test "is swallowed, leaving the message claimed for vt redelivery" do
      {:ok, %{id: msg_id}} =
        with_testing_mode(:manual, fn -> PgQueue.insert(EchoWorker.new(%{})) end)

      [message] = Pgmq.read(@queue, 60, 1)
      {:ok, job} = PgQueue.safe_decode(@queue, message)

      # Acking against a queue that does not exist raises — the same shape as
      # a database blip at archive time. The run must survive it: no crash
      # (which would become a :DOWN, and a mislabeled discard on a final
      # attempt), just a logged :apply_failed.
      log =
        ExUnit.CaptureLog.capture_log(fn ->
          assert :apply_failed = PgQueue.execute_claimed(:task_side_acks_missing, job)
        end)

      assert_received :ran
      assert log =~ "leaving it claimed"

      # The worker ran but its outcome could not be recorded: the message
      # stays claimed on its real queue for the visibility timeout to
      # redeliver, and nothing stamped it with a wrong terminal status.
      assert [%{msg_id: ^msg_id}] = Pgmq.list(@queue)
      assert Pgmq.archived(@queue) == []
    end
  end

  # Spin on get_state until the producer has processed its :DOWN for the
  # killed task: each call yields to the producer's mailbox, so the loop
  # terminates as soon as the fallback has been applied.
  defp wait_until_idle(producer) do
    if :sys.get_state(producer).running == %{} do
      :ok
    else
      wait_until_idle(producer)
    end
  end
end

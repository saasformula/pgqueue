defmodule PgQueue.PauseTest.BlockingWorker do
  @moduledoc false
  use PgQueue.Worker, queue: :pause_tests, max_attempts: 1

  @impl true
  def perform(%PgQueue.Job{args: %{"label" => label}}) do
    send(:pg_queue_pause_test, {:running, label, self()})

    receive do
      :continue -> :ok
    end
  end
end

defmodule PgQueue.PauseTest.EchoWorker do
  @moduledoc false
  use PgQueue.Worker, queue: :pause_tests, max_attempts: 1

  @impl true
  def perform(%PgQueue.Job{}), do: :ok
end

defmodule PgQueue.PauseTest do
  @moduledoc """
  Covers `PgQueue.pause_queue/1` and `resume_queue/1`: a pause is a row in
  `paused_queues` that producers read in the statement that claims, so a
  paused queue claims nothing while the jobs already running finish, and a
  resume wakes the local producer at once.
  """
  use PgQueue.QueueCase, async: false

  @moduletag :capture_log

  import PgQueue.Testing, only: [with_testing_mode: 2]

  alias PgQueue.Pgmq
  alias PgQueue.Producer
  alias PgQueue.PauseTest.BlockingWorker
  alias PgQueue.PauseTest.EchoWorker

  @queue :pause_tests

  setup do
    Pgmq.create(@queue)
    :ok
  end

  describe "pause_queue/1 and resume_queue/1" do
    test "pause a queue until it is resumed, by atom or by name" do
      refute PgQueue.queue_paused?(@queue)

      assert :ok = PgQueue.pause_queue(@queue)
      assert PgQueue.queue_paused?(@queue)
      assert PgQueue.queue_paused?("pause_tests")
      assert "pause_tests" in PgQueue.paused_queues()

      assert :ok = PgQueue.resume_queue("pause_tests")
      refute PgQueue.queue_paused?(@queue)
      refute "pause_tests" in PgQueue.paused_queues()
    end

    test "change nothing when repeated" do
      assert :ok = PgQueue.pause_queue(@queue)
      assert :ok = PgQueue.pause_queue(@queue)
      assert Enum.count(PgQueue.paused_queues(), &(&1 == "pause_tests")) == 1

      assert :ok = PgQueue.resume_queue(@queue)
      assert :ok = PgQueue.resume_queue(@queue)
      refute PgQueue.queue_paused?(@queue)
    end

    test "pausing a queue pgmq does not have is an error" do
      assert {:error, :unknown_queue} = PgQueue.pause_queue(:no_such_queue)
      assert {:error, :unknown_queue} = PgQueue.pause_queue("Not A Queue")
      refute "no_such_queue" in PgQueue.paused_queues()
    end

    test "listing gives the paused queues sorted" do
      Pgmq.create(:pause_tests_b)
      :ok = PgQueue.pause_queue(:pause_tests_b)
      :ok = PgQueue.pause_queue(@queue)

      assert ["pause_tests", "pause_tests_b"] =
               Enum.filter(PgQueue.paused_queues(), &String.starts_with?(&1, "pause_tests"))
    end
  end

  describe "pause_all_queues/0 and resume_all_queues/0" do
    test "pause every existing queue, and resume them all" do
      Pgmq.create("pause_tests_runtime")
      :ok = PgQueue.pause_queue(@queue)

      assert :ok = PgQueue.pause_all_queues()
      assert PgQueue.paused_queues() == Enum.sort(Pgmq.list_queues())
      assert "pause_tests_runtime" in PgQueue.paused_queues()

      # Repeated, it changes nothing.
      assert :ok = PgQueue.pause_all_queues()

      assert :ok = PgQueue.resume_all_queues()
      assert PgQueue.paused_queues() == []
      assert :ok = PgQueue.resume_all_queues()
    end

    test "a queue created later is not paused, and one can be resumed alone" do
      Pgmq.create("pause_tests_b")
      :ok = PgQueue.pause_all_queues()
      Pgmq.create("pause_tests_later")
      refute PgQueue.queue_paused?("pause_tests_later")

      :ok = PgQueue.resume_queue(@queue)
      refute PgQueue.queue_paused?(@queue)
      assert PgQueue.queue_paused?("pause_tests_b")
    end

    test "leave out queues whose name pgqueue can't run" do
      TestRepo.query!("SELECT pgmq.create('pause-odd')")
      :ok = PgQueue.pause_all_queues()
      refute "pause-odd" in PgQueue.paused_queues()
      assert :ok = PgQueue.resume_all_queues()
    end
  end

  describe "a claim with unless_paused: true" do
    test "takes nothing from a paused queue, and leaves its messages untouched" do
      {:ok, msg_id} = Pgmq.send(@queue, %{"n" => 1})
      :ok = PgQueue.pause_queue(@queue)

      assert Pgmq.read(@queue, 30, 5, unless_paused: true) == []
      assert Pgmq.read_grouped_head(@queue, 30, 5, unless_paused: true) == []
      assert [%{msg_id: ^msg_id, read_ct: 0}] = Pgmq.list(@queue)

      :ok = PgQueue.resume_queue(@queue)
      assert [%{msg_id: ^msg_id, read_ct: 1}] = Pgmq.read(@queue, 30, 5, unless_paused: true)
    end

    test "other queues are not held by one queue's pause" do
      Pgmq.create(:pause_tests_other)
      {:ok, msg_id} = Pgmq.send(:pause_tests_other, %{"n" => 1})
      :ok = PgQueue.pause_queue(@queue)

      assert [%{msg_id: ^msg_id}] = Pgmq.read(:pause_tests_other, 30, 5, unless_paused: true)
    end

    test "a plain read ignores the pause" do
      {:ok, _msg_id} = Pgmq.send(@queue, %{"n" => 1})
      :ok = PgQueue.pause_queue(@queue)

      assert [_message] = Pgmq.read(@queue, 30, 5)
    end
  end

  describe "drain_queue/2" do
    test "runs a paused queue's jobs, as Oban.drain_queue/2 does" do
      {:ok, _job} =
        with_testing_mode(:manual, fn -> PgQueue.insert(EchoWorker.new(%{})) end)

      :ok = PgQueue.pause_queue(@queue)

      assert %{completed: 1} = PgQueue.drain_queue(@queue)
      assert PgQueue.queue_paused?(@queue)
    end
  end

  describe "a producer on a paused queue" do
    setup do
      Process.register(self(), :pg_queue_pause_test)
      start_supervised!({Task.Supervisor, name: PgQueue.TaskSupervisor})
      start_supervised!({Registry, keys: :unique, name: PgQueue.Registry})
      :ok
    end

    test "claims nothing until resumed, and resuming wakes it" do
      :ok = PgQueue.pause_queue(@queue)
      {:ok, %{id: msg_id}} = insert("a")

      # A poll every minute: after its first claim, only resume_queue/1's
      # nudge can make it claim within this test.
      start_producer()
      refute_receive {:running, "a", _pid}, 300

      :ok = PgQueue.resume_queue(@queue)
      assert_receive {:running, "a", pid}, 2_000
      send(pid, :continue)
      assert wait_until(fn -> archived_status(msg_id) == "completed" end)
    end

    test "claims nothing while every queue is paused, and resuming all wakes it" do
      :ok = PgQueue.pause_all_queues()
      {:ok, %{id: msg_id}} = insert("all")
      start_producer()
      refute_receive {:running, "all", _pid}, 300

      :ok = PgQueue.resume_all_queues()
      assert_receive {:running, "all", pid}, 2_000
      send(pid, :continue)
      assert wait_until(fn -> archived_status(msg_id) == "completed" end)
    end

    test "finishes the jobs it is running, and claims no more" do
      {:ok, %{id: first}} = insert("first")
      {:ok, %{id: second}} = insert("second")

      start_producer()
      assert_receive {:running, "first", pid}, 2_000

      :ok = PgQueue.pause_queue(@queue)
      send(pid, :continue)

      # The finished job is archived and frees the slot; the top-up claim that
      # follows takes nothing.
      assert wait_until(fn -> archived_status(first) == "completed" end)
      refute_receive {:running, "second", _pid}, 300
      assert [%{msg_id: ^second, read_ct: 0}] = Pgmq.list(@queue)

      :ok = PgQueue.resume_queue(@queue)
      assert_receive {:running, "second", pid}, 2_000
      send(pid, :continue)
      assert wait_until(fn -> archived_status(second) == "completed" end)
    end
  end

  describe "PgQueue.Initializer" do
    test "creates the paused_queues table when it is missing" do
      TestRepo.query!("DROP TABLE paused_queues")
      refute table_exists?()

      assert :ignore = PgQueue.Initializer.start_link(queues: [@queue])
      assert table_exists?()
      assert :ok = PgQueue.pause_queue(@queue)
    end

    test "runs no query without a queue, so it boots while the database is down" do
      TestRepo.query!("DROP TABLE paused_queues")

      assert :ignore = PgQueue.Initializer.start_link(queues: [])
      refute table_exists?()
    end

    # On real connections: the sandbox would run every boot on one.
    test "instances booting together, during an install, all find or create the table" do
      unboxed = &Ecto.Adapters.SQL.Sandbox.unboxed_run(TestRepo, &1)
      on_exit(fn -> unboxed.(fn -> PgQueue.Pause.ensure_table(TestRepo) end) end)
      unboxed.(fn -> TestRepo.query!("DROP TABLE paused_queues") end)
      test = self()

      install =
        Task.async(fn ->
          unboxed.(fn ->
            TestRepo.transact(fn ->
              PgQueue.Migration.install_pgmq(TestRepo)
              send(test, :installed)
              Process.sleep(200)
              {:ok, :done}
            end)
          end)
        end)

      assert_receive :installed, 5_000

      boots =
        for _ <- 1..5 do
          Task.async(fn -> unboxed.(fn -> PgQueue.Pause.ensure_table(TestRepo) end) end)
        end

      assert Task.await_many(boots) == List.duplicate(:ok, 5)
      assert {:ok, :done} = Task.await(install)
    end
  end

  defp insert(label) do
    with_testing_mode(:manual, fn -> PgQueue.insert(BlockingWorker.new(%{"label" => label})) end)
  end

  defp start_producer do
    start_supervised!(
      {Producer, queue: @queue, concurrency: 1, poll_interval: 60_000, job_timeout: 60_000}
    )
  end

  defp archived_status(msg_id) do
    Enum.find_value(Pgmq.archived(@queue), fn archived ->
      if archived.msg_id == msg_id, do: archived.status
    end)
  end

  defp table_exists? do
    %{rows: [[exists?]]} = TestRepo.query!("SELECT to_regclass('paused_queues') IS NOT NULL")
    exists?
  end

  defp wait_until(fun, timeout_ms \\ 2_000) do
    deadline = System.monotonic_time(:millisecond) + timeout_ms

    Stream.repeatedly(fn ->
      cond do
        fun.() -> true
        System.monotonic_time(:millisecond) > deadline -> false
        true -> Process.sleep(20) && nil
      end
    end)
    |> Enum.find(&is_boolean/1)
  end
end

defmodule PgQueue.StartStopTest.Blocking do
  @moduledoc false
  use PgQueue.Worker, queue: :sst_main, max_attempts: 1

  @impl true
  def perform(%PgQueue.Job{queue: queue, args: %{"label" => label}}) do
    send(:pg_queue_start_stop_test, {:running, queue, label, self()})

    receive do
      :continue -> :ok
    end
  end
end

defmodule PgQueue.StartStopTest do
  @moduledoc """
  Covers `PgQueue.start_queue/2` and `stop_queue/2` (saasformula/pgqueue#57):
  a stop lets the running jobs finish and outlasts crashes and scans, a start
  runs a queue like a configured one, and both reach the other nodes.
  """
  use PgQueue.QueueCase, async: false

  import PgQueue.Testing, only: [with_testing_mode: 2]

  alias PgQueue.Discovery
  alias PgQueue.LocalQueues
  alias PgQueue.Notifier
  alias PgQueue.Pgmq
  alias PgQueue.Producer
  alias PgQueue.QueueManager
  alias PgQueue.Queues
  alias PgQueue.StartStopTest.Blocking

  @moduletag :capture_log

  setup do
    Process.register(self(), :pg_queue_start_stop_test)
    start_supervised!({Task.Supervisor, name: PgQueue.TaskSupervisor})
    start_supervised!({Registry, keys: :unique, name: PgQueue.Registry})
    Enum.each(~w(sst_main sst_other sst_extra), &Pgmq.create/1)
    :ok
  end

  describe "stop_queue/2" do
    test "lets the running jobs finish, claims no more, and leaves other queues alone" do
      start_queues(sst_main: 2, sst_other: 1)
      other = producer(:sst_other)
      %{id: first} = insert(:sst_main, "a")
      %{id: second} = insert(:sst_main, "b")
      nudge(:sst_main)
      a = assert_running(:sst_main, "a")
      b = assert_running(:sst_main, "b")

      assert :ok = PgQueue.stop_queue(:sst_main)
      %{id: waiting} = insert(:sst_main, "c")
      nudge(:sst_main)

      # The slot the first job frees is not filled again.
      send(a, :continue)
      assert eventually(fn -> status(:sst_main, first) == "completed" end)
      refute_receive {:running, :sst_main, "c", _pid}, 200
      assert producer(:sst_main)
      assert Process.alive?(b)

      send(b, :continue)
      assert eventually(fn -> producer(:sst_main) == nil end)
      assert status(:sst_main, second) == "completed"
      assert [%{msg_id: ^waiting, read_ct: 0}] = Pgmq.list(:sst_main)
      assert producer(:sst_other) == other
    end

    test "is not undone by the check, a scan, a created notice or a crash" do
      start_queues(sst_main: 1, sst: [prefix: "sst_", concurrency: 1])
      assert running() == ["sst_extra", "sst_main", "sst_other"]

      assert :ok = PgQueue.stop_queue(:sst_main)
      assert :ok = PgQueue.stop_queue("sst_extra")
      assert eventually(fn -> running() == ["sst_other"] end)

      settle()
      Discovery.queue_created("sst_extra")
      settle()
      assert running() == ["sst_other"]

      for process <- [QueueManager, PgQueue.QueueSupervisor] do
        old = Process.whereis(process)
        # Idle first: killed in a read, it would take the sandbox with it.
        :sys.get_state(producer("sst_other"))
        GenServer.stop(process, :crash)
        assert eventually(fn -> Process.whereis(process) not in [nil, old] end)
        assert eventually(fn -> Process.whereis(Discovery) != nil end)
        settle()
        assert eventually(fn -> running() == ["sst_other"] end)
      end
    end

    test "stops a queue discovery has yet to find" do
      Pgmq.drop("sst_extra")
      start_queues(sst: [prefix: "sst_extra", concurrency: 1])
      assert :ok = PgQueue.stop_queue("sst_extra")

      Pgmq.create("sst_extra")
      Discovery.queue_created("sst_extra")
      settle()
      assert running() == []

      assert :ok = PgQueue.start_queue("sst_extra")
      assert running() == ["sst_extra"]
    end

    test "a producer that crashes while stopping claims nothing when restarted" do
      start_queues(sst_main: 1)
      insert(:sst_main, "a")
      nudge(:sst_main)
      job = assert_running(:sst_main, "a")
      %{id: waiting} = insert(:sst_main, "b")

      :ok = PgQueue.stop_queue(:sst_main)
      pid = producer(:sst_main)
      :sys.get_state(pid)
      GenServer.stop(pid, :crash)

      assert eventually(fn -> producer(:sst_main) == nil and supervisors() == 0 end)
      settle()
      assert running() == []
      assert [_running, %{msg_id: ^waiting, read_ct: 0}] = Pgmq.list(:sst_main)
      send(job, :continue)
      assert eventually(fn -> length(Pgmq.list(:sst_main)) == 1 end)
    end

    test "is :ok for a queue that doesn't run, and refuses bad arguments" do
      start_queues(sst_main: 1)
      assert :ok = PgQueue.stop_queue("sst_extra")
      assert :ok = PgQueue.stop_queue(:sst_main)
      assert :ok = PgQueue.stop_queue(:sst_main)

      assert_raise ArgumentError, fn -> PgQueue.stop_queue("Not A Queue") end
      assert_raise ArgumentError, fn -> PgQueue.stop_queue(:sst_main, concurrency: 1) end
    end
  end

  describe "start_queue/2" do
    test "runs a queue the config doesn't name, with its own options" do
      start_queues([])
      assert running() == []

      assert :ok =
               PgQueue.start_queue(:sst_extra,
                 concurrency: 2,
                 poll_interval: 5_000,
                 job_timeout: 90_000
               )

      assert %{concurrency: 2, poll_interval: 5_000, job_timeout: 90_000, fifo: false} =
               :sys.get_state(producer("sst_extra"))

      insert("sst_extra", "a")
      nudge("sst_extra")
      send(assert_running("sst_extra", "a"), :continue)
    end

    test "leaves a queue that already runs as it is" do
      start_queues(sst_main: 3)
      pid = producer(:sst_main)
      assert :ok = PgQueue.start_queue("sst_main", concurrency: 9)
      assert producer(:sst_main) == pid
      assert %{concurrency: 3} = :sys.get_state(pid)
    end

    test "starts a stopped queue again, with the config's options unless given" do
      start_queues(sst_main: [concurrency: 3, poll_interval: 40_000])
      :ok = PgQueue.stop_queue(:sst_main)
      assert eventually(fn -> supervisors() == 0 end)

      assert :ok = PgQueue.start_queue(:sst_main, concurrency: 4)
      assert %{concurrency: 4, poll_interval: 40_000} = :sys.get_state(producer(:sst_main))
    end

    # The producer is on its way out, or gone with its supervisor still up.
    test "starts a queue again right after its stop" do
      start_queues(sst_main: 1)

      for _ <- 1..50 do
        :ok = PgQueue.stop_queue(:sst_main)
        :ok = PgQueue.start_queue(:sst_main)
      end

      assert eventually(fn ->
               pid = producer(:sst_main)
               pid && Process.alive?(pid) && !:sys.get_state(pid).draining
             end)

      insert(:sst_main, "again")
      nudge(:sst_main)
      send(assert_running(:sst_main, "again"), :continue)
      assert supervisors() == 1
    end

    test "carries on a queue that is still finishing its jobs, never past its concurrency" do
      start_queues(sst_main: 1)
      insert(:sst_main, "a")
      nudge(:sst_main)
      a = assert_running(:sst_main, "a")
      insert(:sst_main, "b")
      insert(:sst_main, "c")

      :ok = PgQueue.stop_queue(:sst_main)
      pid = producer(:sst_main)
      :ok = PgQueue.start_queue(:sst_main, concurrency: 2)

      b = assert_running(:sst_main, "b")
      refute_receive {:running, :sst_main, "c", _pid}, 200
      assert producer(:sst_main) == pid

      # A crash later on keeps the options it was started again with.
      GenServer.stop(pid, :crash)
      assert eventually(fn -> producer(:sst_main) not in [nil, pid] end)
      assert %{concurrency: 2} = :sys.get_state(producer(:sst_main))
      send(a, :continue)
      send(b, :continue)
      send(assert_running(:sst_main, "c"), :continue)
      assert eventually(fn -> Pgmq.list(:sst_main) == [] end)
    end

    test "a queue whose producer kept crashing is started again at the next check" do
      start_queues(sst_main: 1)
      :ok = PgQueue.start_queue("sst_extra", concurrency: 5)

      for queue <- [:sst_main, "sst_extra"] do
        for _crash <- 1..4 do
          assert eventually(fn -> producer(queue) != nil end)
          pid = producer(queue)
          :sys.get_state(pid)
          GenServer.stop(pid, :crash)
        end
      end

      assert eventually(fn -> supervisors() == 0 end)
      settle()
      assert running() == ["sst_extra", "sst_main"]
      assert %{concurrency: 5} = :sys.get_state(producer("sst_extra"))
    end

    test "a started queue is stopped once dropped, by a node with discovery" do
      start_queues(wf: [prefix: "wf_", concurrency: 1])
      :ok = PgQueue.start_queue("sst_extra")
      Pgmq.drop("sst_extra")
      settle()
      assert eventually(fn -> running() == [] end)

      Pgmq.create("sst_extra")
      settle()
      assert running() == []
    end

    test "a started queue is pruned" do
      start_queues([])
      :ok = PgQueue.start_queue("sst_extra")
      {:ok, msg_id} = Pgmq.send("sst_extra", %{"x" => 1})
      Pgmq.archive("sst_extra", msg_id, "completed")
      TestRepo.query!("UPDATE pgmq.a_sst_extra SET archived_at = now() - interval '1 day'")

      pruner =
        start_supervised!({PgQueue.Pruner, queues: [], max_age: 60, interval: :timer.hours(1)})

      send(pruner, :prune)
      :sys.get_state(pruner)
      assert Pgmq.archived("sst_extra") == []
    end

    test "creates no queue, and the paused_queues table when it is missing" do
      TestRepo.query!("DROP TABLE paused_queues")
      start_queues([])
      assert {:error, :unknown_queue} = PgQueue.start_queue("sst_missing")
      refute Pgmq.exists?("sst_missing")

      assert :ok = PgQueue.start_queue("sst_extra")
      assert PgQueue.paused_queues() == []
    end

    test "refuses invalid options" do
      start_queues([])

      for opts <- [
            [concurrency: -1],
            [concurrency: "2"],
            [concurrency: nil],
            [poll_interval: 0],
            [job_timeout: 0],
            [fifo: 1],
            [prefix: "sst_"]
          ] do
        assert_raise ArgumentError, ~r/invalid option for start_queue/, fn ->
          PgQueue.start_queue("sst_extra", opts)
        end
      end

      assert_raise ArgumentError, fn -> PgQueue.start_queue("Not A Queue") end
    end

    test "start and stop are an error where no queue runs" do
      assert {:error, :not_running} = PgQueue.start_queue(:sst_main)
      assert {:error, :not_running} = PgQueue.stop_queue(:sst_main)
    end
  end

  describe "with notify: true" do
    test "the notifier follows a start and a stop, also across its own restart" do
      main = Pgmq.notify_channel("sst_main")
      extra = Pgmq.notify_channel("sst_extra")
      start_notifier([:sst_main])
      start_queues([sst_main: 1], notify: true)

      :ok = PgQueue.start_queue("sst_extra", local_only: true)
      :ok = PgQueue.stop_queue(:sst_main, local_only: true)
      :sys.get_state(QueueManager)
      assert %{channels: channels} = :sys.get_state(Notifier)
      assert channels == %{extra => "sst_extra"}
      assert Pgmq.notify_disabled(["sst_extra"]) == []

      stop_supervised!(Notifier)
      start_notifier([:sst_main])
      assert %{channels: ^channels} = :sys.get_state(Notifier)

      :ok = PgQueue.start_queue(:sst_main, local_only: true)
      assert %{channels: %{^main => :sst_main}} = :sys.get_state(Notifier)
    end

    test "a change made on another node is made here" do
      start_notifier([:sst_main])
      start_queues([sst_main: 1], notify: true)

      signal(%{
        action: "start_queue",
        queue: "sst_extra",
        opts: %{concurrency: 4, job_timeout: :infinity},
        origin: "other"
      })

      assert %{concurrency: 4, job_timeout: :infinity} = :sys.get_state(producer("sst_extra"))

      signal(%{action: "stop_queue", queue: "sst_main", opts: %{}, origin: "other"})
      assert eventually(fn -> running() == ["sst_extra"] end)
    end

    test "signals this version doesn't know, or can't read, are ignored" do
      start_notifier([:sst_main])
      start_queues([sst_main: 1], notify: true)
      manager = Process.whereis(QueueManager)

      signal(%{action: "scale_queue", queue: "sst_main", opts: %{}, origin: "other"})
      signal(%{action: "start_queue", queue: "sst_extra", opts: %{new: 1}, origin: "other"})
      signal(%{action: "start_queue", queue: "sst_extra", opts: %{fifo: 7}, origin: "other"})
      signal(%{action: "stop_queue", queue: "Bad Name", opts: %{}, origin: "other"})
      signal(%{action: "stop_queue"})
      signal([1])
      raw_signal("not json")

      assert Process.whereis(QueueManager) == manager
      assert running() == ["sst_main"]
    end

    # Outside the sandbox, since a notification is only delivered on commit.
    test "a change is sent to the other nodes unless local_only, and our own echo is skipped" do
      {:ok, conn} =
        TestRepo.config()
        |> Keyword.take([:hostname, :port, :database, :username, :password])
        |> Keyword.put(:sync_connect, true)
        |> Postgrex.Notifications.start_link()

      channel = Pgmq.signal_channel()
      {:ok, _ref} = Postgrex.Notifications.listen(conn, channel)
      start_queues([sst_main: 1], notify: true)

      with_notify(fn ->
        Ecto.Adapters.SQL.Sandbox.unboxed_run(TestRepo, fn ->
          :ok = PgQueue.stop_queue(:sst_main, local_only: true)
          :ok = PgQueue.stop_queue(:sst_main)
        end)
      end)

      assert_receive {:notification, ^conn, _ref, ^channel, payload}, 5_000
      assert %{"action" => "stop_queue", "queue" => "sst_main"} = Jason.decode!(payload)
      refute_receive {:notification, ^conn, _ref, ^channel, _payload}, 200
      GenServer.stop(conn)

      # It comes in after the queue was started again here.
      :ok = PgQueue.start_queue(:sst_main, local_only: true)
      QueueManager.signal(payload)
      :sys.get_state(QueueManager)
      refute QueueManager.stopped?(:sst_main)
    end
  end

  # --- helpers ------------------------------------------------------------

  defp start_queues(entries, opts \\ []) do
    start_supervised!(
      {LocalQueues,
       queues: Queues.parse!(entries),
       scan_interval: :timer.hours(1),
       poll_interval: 60_000,
       job_timeout: 60_000,
       notify: Keyword.get(opts, :notify, false)}
    )

    if Process.whereis(Discovery), do: :sys.get_state(Discovery)
  end

  defp start_notifier(queues) do
    pid = start_supervised!({Notifier, queues: queues})
    :sys.get_state(pid)
  end

  # Runs the manager's check and discovery's scan now.
  defp settle do
    for process <- [Discovery, QueueManager], pid = Process.whereis(process) do
      send(pid, :scan)
      send(pid, :check)
      :sys.get_state(pid)
    end
  end

  defp signal(payload), do: payload |> Jason.encode!() |> raw_signal()

  defp raw_signal(payload) do
    send(Notifier, {:notification, self(), make_ref(), Pgmq.signal_channel(), payload})
    :sys.get_state(Notifier)
    :sys.get_state(QueueManager)
  end

  defp insert(queue, label) do
    {:ok, job} =
      with_testing_mode(:manual, fn ->
        PgQueue.insert(Blocking.new(%{"label" => label}, queue: queue))
      end)

    job
  end

  defp nudge(queue), do: send(producer(queue), :notify)

  defp assert_running(queue, label) do
    assert_receive {:running, ^queue, ^label, pid}, 2_000
    pid
  end

  defp running, do: Producer.running_queues() |> Enum.map(&to_string/1) |> Enum.sort()

  defp supervisors, do: DynamicSupervisor.count_children(PgQueue.QueueSupervisor).active

  defp producer(queue) do
    case Registry.lookup(PgQueue.Registry, {:producer, queue}) do
      [{pid, _value}] -> if Process.alive?(pid), do: pid
      [] -> nil
    end
  end

  defp status(queue, msg_id) do
    Enum.find_value(Pgmq.archived(queue), &(&1.msg_id == msg_id && &1.status))
  end

  defp eventually(fun, attempts \\ 100) do
    cond do
      fun.() -> true
      attempts == 0 -> false
      true -> Process.sleep(20) && eventually(fun, attempts - 1)
    end
  end

  defp with_notify(fun) do
    previous = Application.get_env(:pgqueue, PgQueue, [])
    Application.put_env(:pgqueue, PgQueue, Keyword.put(previous, :notify, true))

    try do
      fun.()
    after
      Application.put_env(:pgqueue, PgQueue, previous)
    end
  end
end

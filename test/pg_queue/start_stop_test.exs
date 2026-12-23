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

defmodule PgQueue.StartStopTest.UnreachableRepo do
  @moduledoc false
  def in_transaction?, do: false
  def query!(_sql, _params, _opts), do: raise("unreachable")
end

defmodule PgQueue.StartStopTest.BlockedRepo do
  @moduledoc false
  def query!(_sql, _params, _opts) do
    send(:pg_queue_start_stop_test, {:query, self()})

    receive do
      :continue -> raise "blocked"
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
  alias PgQueue.StartStopTest.BlockedRepo
  alias PgQueue.StartStopTest.Blocking
  alias PgQueue.StartStopTest.UnreachableRepo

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
                 job_timeout: 90_000,
                 heartbeat: 20_000
               )

      assert %{concurrency: 2, poll_interval: 5_000, job_timeout: 90_000, fifo: false} =
               state = :sys.get_state(producer("sst_extra"))

      assert state.heartbeat == 20_000

      %{id: msg_id} = insert("sst_extra", "a")
      nudge("sst_extra")
      send(assert_running("sst_extra", "a"), :continue)
      assert eventually(fn -> status("sst_extra", msg_id) == "completed" end)
    end

    # Between two renewals the claim would lapse, and the job run twice.
    test "refuses a heartbeat that isn't shorter than the job_timeout it comes to" do
      start_queues([sst_main: [concurrency: 1, job_timeout: 90_000]], heartbeat: 20_000)
      refused = ~r/renews its claim every .*, so its :job_timeout must be finite and longer/

      for {queue, opts} <- [
            {"sst_extra", [job_timeout: 5_000, heartbeat: 5_000]},
            # Against the global heartbeat, then the entry's job_timeout.
            {"sst_extra", [job_timeout: 10_000]},
            {"sst_extra", [job_timeout: :infinity]},
            {:sst_main, [heartbeat: 90_000]}
          ] do
        assert_raise ArgumentError, refused, fn -> PgQueue.start_queue(queue, opts) end
      end

      assert running() == ["sst_main"]
      assert :ok = PgQueue.start_queue("sst_extra", job_timeout: 10_000, heartbeat: 2_000)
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

      %{id: msg_id} = insert(:sst_main, "again")
      nudge(:sst_main)
      send(assert_running(:sst_main, "again"), :continue)
      assert eventually(fn -> status(:sst_main, msg_id) == "completed" end)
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

    test "a started queue dropped and created again while a scan runs is left alone" do
      start_queues(wf: [prefix: "wf_", concurrency: 1])
      :ok = PgQueue.start_queue("sst_extra")
      pid = producer("sst_extra")

      # The scan lists the queues, then waits for the manager.
      Pgmq.drop("sst_extra")
      :sys.suspend(QueueManager)
      send(Discovery, :scan)
      waiting = {:message_queue_len, 1}
      assert eventually(fn -> Process.info(manager(), :message_queue_len) == waiting end)
      Pgmq.create("sst_extra")
      :sys.resume(QueueManager)

      :sys.get_state(Discovery)
      assert producer("sst_extra") == pid
    end

    # Its index waits for every open transaction that wrote to the queue, the
    # caller's own included.
    test "a fifo queue that waits for its index keeps no other start or stop waiting" do
      start_queues(sst_main: 1)
      :sys.get_state(producer(:sst_main))
      PgQueue.Testing.put_repo(BlockedRepo)
      on_exit(fn -> PgQueue.Testing.put_repo(TestRepo) end)

      assert :ok = GenServer.call(QueueManager, {:start, "sst_extra", [fifo: true]}, 1_000)
      assert_receive {:query, pid}, 1_000
      assert pid == producer("sst_extra")
      assert :ok = GenServer.call(QueueManager, {:stop, "sst_main"}, 1_000)

      PgQueue.Testing.put_repo(TestRepo)
      send(pid, :continue)
      assert %{fifo: true} = :sys.get_state(pid)
    end

    test "a fifo queue that waits for its index keeps no shutdown waiting" do
      start_queues([])
      PgQueue.Testing.put_repo(BlockedRepo)
      on_exit(fn -> PgQueue.Testing.put_repo(TestRepo) end)
      assert :ok = GenServer.call(QueueManager, {:start, "sst_extra", [fifo: true]}, 1_000)
      assert_receive {:query, _pid}, 1_000

      # Not the 5 s its supervisor would give it.
      {took, :ok} = :timer.tc(fn -> stop_supervised!(LocalQueues) end, :millisecond)
      assert took < 1_000
    end

    # Even an index that is there waits for the queue's open transactions, and
    # a shutdown would wait with it, too long to hand the running job back.
    test "a fifo queue that carries on doesn't make its index again" do
      start_queues(sst_main: [concurrency: 1, fifo: true])
      insert(:sst_main, "a")
      nudge(:sst_main)
      job = assert_running(:sst_main, "a")
      :ok = PgQueue.stop_queue(:sst_main)
      pid = producer(:sst_main)

      PgQueue.Testing.put_repo(BlockedRepo)
      on_exit(fn -> PgQueue.Testing.put_repo(TestRepo) end)
      assert :ok = GenServer.call(QueueManager, {:start, "sst_main", []}, 1_000)
      refute_receive {:query, ^pid}, 200
      assert %{draining: false, fifo: true} = :sys.get_state(pid)

      PgQueue.Testing.put_repo(TestRepo)
      stop_supervised!(LocalQueues)
      refute Process.alive?(job)
      assert [%{read_ct: 0}] = Pgmq.list(:sst_main)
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
            [heartbeat: 0],
            [heartbeat: :infinity],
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

  describe "the running jobs" do
    test "are handed back when the node shuts down, a stopped queue's too" do
      start_queues(sst_main: 1, sst_other: 1)

      jobs =
        for queue <- [:sst_main, :sst_other] do
          insert(queue, "a")
          nudge(queue)
          assert_running(queue, "a")
        end

      :ok = PgQueue.stop_queue(:sst_main)
      stop_supervised!(LocalQueues)

      refute Enum.any?(jobs, &Process.alive?/1)
      for queue <- [:sst_main, :sst_other], do: assert([%{read_ct: 1}] = Pgmq.read(queue, 60, 1))
    end

    # There is no message left to hand back, and its owner may well have
    # dropped it from the job itself.
    test "run on when their queue is dropped" do
      start_queues(sst: [prefix: "sst_extra", concurrency: 1])
      insert("sst_extra", "a")
      nudge("sst_extra")
      job = assert_running("sst_extra", "a")

      Pgmq.drop("sst_extra")
      settle()
      assert eventually(fn -> running() == [] and supervisors() == 0 end)

      ref = Process.monitor(job)
      send(job, :continue)
      assert_receive {:DOWN, ^ref, :process, ^job, :normal}, 2_000
    end

    # A producer traps exits to hand its jobs back, but must not outlive the
    # registry: with no name, neither a stop nor the notifier would find it.
    test "run on when the registry crashes, and their producer gets its name back" do
      start_queues(sst_main: 1)
      %{id: msg_id} = insert(:sst_main, "a")
      nudge(:sst_main)
      job = assert_running(:sst_main, "a")
      old = producer(:sst_main)
      :sys.get_state(old)

      [{_id, partition, _type, _modules}] = Supervisor.which_children(PgQueue.Registry)
      Process.exit(partition, :kill)

      assert eventually(fn -> not Process.alive?(old) end)
      # Should its restarts run out before the registry is back, the manager's
      # next check starts the queue again.
      assert eventually(fn ->
               settle()
               producer(:sst_main) != nil
             end)

      send(job, :continue)
      assert eventually(fn -> status(:sst_main, msg_id) == "completed" end)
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
        opts: %{concurrency: 4, job_timeout: :infinity}
      })

      assert %{concurrency: 4, job_timeout: :infinity} = :sys.get_state(producer("sst_extra"))

      signal(%{
        action: "start_queue",
        queue: "sst_other",
        opts: %{job_timeout: 90_000, heartbeat: 20_000}
      })

      assert %{job_timeout: 90_000, heartbeat: 20_000} = :sys.get_state(producer("sst_other"))
      :ok = PgQueue.stop_queue("sst_other", local_only: true)

      signal(%{action: "stop_queue", queue: "sst_main", opts: %{}})
      assert eventually(fn -> running() == ["sst_extra"] end)
    end

    # The node that sent it checked its options against its own config.
    test "a start that doesn't fit this node's config is not made here" do
      start_notifier([])
      start_queues([], notify: true, heartbeat: 20_000)

      signal(%{action: "start_queue", queue: "sst_extra", opts: %{job_timeout: 10_000}})
      settle()
      assert running() == []

      signal(%{action: "start_queue", queue: "sst_extra", opts: %{job_timeout: 90_000}})
      assert %{heartbeat: 20_000} = :sys.get_state(producer("sst_extra"))
    end

    test "signals this version doesn't know, or can't read, are ignored" do
      start_notifier([:sst_main])
      start_queues([sst_main: 1], notify: true)
      manager = Process.whereis(QueueManager)

      signal(%{action: "scale_queue", queue: "sst_main", opts: %{}})
      signal(%{action: "start_queue", queue: "sst_extra", opts: %{new: 1}})
      signal(%{action: "start_queue", queue: "sst_extra", opts: %{fifo: 7}})
      signal(%{action: "stop_queue", queue: "Bad Name", opts: %{}})
      signal(%{action: "stop_queue"})
      signal([1])
      raw_signal("not json")

      assert Process.whereis(QueueManager) == manager
      assert running() == ["sst_main"]
    end

    test "a queue started again by the check is covered, also by a notifier that restarted" do
      start_notifier([])
      start_queues([], notify: true)
      :ok = PgQueue.start_queue("sst_extra", local_only: true)

      for _crash <- 1..4 do
        assert eventually(fn -> producer("sst_extra") != nil end)
        pid = producer("sst_extra")
        :sys.get_state(pid)
        GenServer.stop(pid, :crash)
      end

      assert eventually(fn -> supervisors() == 0 end)
      stop_supervised!(Notifier)
      assert %{channels: channels} = start_notifier([])
      assert channels == %{}

      settle()
      assert running() == ["sst_extra"]
      assert Map.values(:sys.get_state(Notifier).channels) == ["sst_extra"]
    end

    test "a stopped queue that runs again after a restart of the tree is covered again" do
      start_notifier([:sst_main])
      start_queues([sst_main: 1], notify: true)
      :ok = PgQueue.stop_queue(:sst_main, local_only: true)
      :sys.get_state(QueueManager)
      assert :sys.get_state(Notifier).channels == %{}

      stop_supervised!(LocalQueues)
      start_queues([sst_main: 1], notify: true)
      assert Map.values(:sys.get_state(Notifier).channels) == [:sst_main]
    end
  end

  # These send real notifications, from outside the sandbox: a notification is
  # only delivered on commit.
  describe "a change that is signalled" do
    test "is made here once our own signal is heard, and sent to every node" do
      listen()
      start_notifier([:sst_main], sync_connect: true)
      start_queues([sst_main: 1], notify: true)

      committed(fn ->
        :ok = PgQueue.stop_queue(:sst_main, local_only: true)
        QueueManager.run("sst_main")
        :ok = PgQueue.stop_queue(:sst_main)
      end)

      # Made by the time the call returned.
      assert QueueManager.stopped?(:sst_main)
      assert [%{"action" => "stop_queue", "queue" => "sst_main"}] = signals()
    end

    test "in a transaction, is made here after the commit, in the order of the signals" do
      start_notifier([:sst_main], sync_connect: true)
      start_queues([sst_main: 1], notify: true)

      committed(fn ->
        TestRepo.transact(fn ->
          :ok = PgQueue.stop_queue(:sst_main)
          Process.sleep(100)
          refute QueueManager.stopped?(:sst_main)

          # Another node's, committed first.
          signal(%{action: "stop_queue", queue: "sst_main", opts: %{}})
          signal(%{action: "start_queue", queue: "sst_main", opts: %{}})
          refute QueueManager.stopped?(:sst_main)
          {:ok, :done}
        end)
      end)

      assert eventually(fn -> QueueManager.stopped?(:sst_main) end)
    end

    test "in a transaction that rolls back, is made nowhere" do
      listen()
      start_notifier([:sst_main], sync_connect: true)
      start_queues([sst_main: 1], notify: true)

      committed(fn ->
        TestRepo.transact(fn ->
          :ok = PgQueue.stop_queue(:sst_main)
          {:error, :rolled_back}
        end)
      end)

      assert signals() == []
      refute QueueManager.stopped?(:sst_main)
    end

    # Postgres delivers equal payloads of one transaction only once.
    test "is sent each time, also when repeated in one transaction" do
      listen()
      start_queues([sst_main: 1], notify: true)

      committed(fn ->
        TestRepo.transact(fn ->
          :ok = PgQueue.stop_queue(:sst_main)
          :ok = PgQueue.stop_queue(:sst_main)
          {:ok, :done}
        end)
      end)

      assert [%{"id" => first}, %{"id" => second}] = signals()
      assert first != second
    end

    test "is made here all the same when our own signal is not heard" do
      start_queues([sst_main: 1], notify: true, signal_timeout: 50)
      committed(fn -> :ok = PgQueue.stop_queue(:sst_main) end)
      assert QueueManager.stopped?(:sst_main)
    end

    test "is made nowhere when the signal can't be sent" do
      start_queues([sst_main: 1], notify: true, signal_timeout: 50)
      PgQueue.Testing.put_repo(UnreachableRepo)
      on_exit(fn -> PgQueue.Testing.put_repo(TestRepo) end)

      with_notify(fn ->
        assert_raise RuntimeError, "unreachable", fn -> PgQueue.stop_queue(:sst_main) end
      end)

      Process.sleep(100)
      refute QueueManager.stopped?(:sst_main)
      assert :sys.get_state(QueueManager).awaited == %{}

      # Nor is anything left behind in the caller.
      assert Process.info(self(), :monitors) == {:monitors, []}
      refute_received _message
    end
  end

  # --- helpers ------------------------------------------------------------

  defp start_queues(entries, opts \\ []) do
    defaults = [
      queues: Queues.parse!(entries),
      scan_interval: :timer.hours(1),
      poll_interval: 60_000,
      job_timeout: 60_000,
      notify: false
    ]

    start_supervised!({LocalQueues, Keyword.merge(defaults, opts)})

    if Process.whereis(Discovery), do: :sys.get_state(Discovery)
  end

  defp start_notifier(queues, opts \\ []) do
    pid = start_supervised!({Notifier, [queues: queues] ++ opts})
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

  # Another node's ear: this process receives every signal committed.
  defp listen do
    conn =
      start_supervised!(%{
        id: :other_node,
        start: {Postgrex.Notifications, :start_link, [[sync_connect: true] ++ conn_opts()]}
      })

    {:ok, _ref} = Postgrex.Notifications.listen(conn, Pgmq.signal_channel())
  end

  defp conn_opts,
    do: Keyword.take(TestRepo.config(), [:hostname, :port, :database, :username, :password])

  defp signals do
    receive do
      {:notification, _conn, _ref, _channel, payload} -> [Jason.decode!(payload) | signals()]
    after
      300 -> []
    end
  end

  defp committed(fun),
    do: with_notify(fn -> Ecto.Adapters.SQL.Sandbox.unboxed_run(TestRepo, fun) end)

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

  defp manager, do: Process.whereis(QueueManager)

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

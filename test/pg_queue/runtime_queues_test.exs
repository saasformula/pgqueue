defmodule PgQueue.RuntimeQueuesTest.Echo do
  @moduledoc false
  use PgQueue.Worker, queue: :default

  @impl true
  def perform(%PgQueue.Job{queue: queue, args: args}) do
    send(:pg_queue_runtime_queues_test, {:ran, queue, args})
    :ok
  end
end

defmodule PgQueue.RuntimeQueuesTest do
  @moduledoc """
  Covers queues created at runtime (saasformula/pgqueue#16): prefix entries in
  the `queues:` config, `PgQueue.Discovery` starting and stopping their
  producers, and the notifier and pruner covering them.
  """
  use PgQueue.QueueCase, async: false

  import ExUnit.CaptureLog
  import PgQueue.Testing, only: [with_testing_mode: 2]

  alias PgQueue.Discovery
  alias PgQueue.LocalQueues
  alias PgQueue.Pgmq
  alias PgQueue.Producer
  alias PgQueue.QueueManager
  alias PgQueue.Queues
  alias PgQueue.RuntimeQueuesTest.Echo

  @moduletag :capture_log

  setup do
    Process.register(self(), :pg_queue_runtime_queues_test)
    :ok
  end

  describe "prefix entries" do
    test "an exact entry wins, then the longest prefix" do
      queues =
        Queues.parse!([
          {:default, 10},
          {:rtq, [prefix: "rtq_", concurrency: 5]},
          {:rtq_big,
           [prefix: "rtq_big_", concurrency: 8, poll_interval: 30_000, job_timeout: 300_000]},
          {"rtq_one", 2}
        ])

      assert Queues.exact?(queues, "rtq_one")
      refute Queues.exact?(queues, "rtq_two")

      assert Queues.prefix_match(queues, "rtq_two") == [
               concurrency: 5,
               fifo: false,
               poll_interval: nil,
               job_timeout: nil,
               heartbeat: nil
             ]

      assert Queues.prefix_match(queues, "rtq_big_x") == [
               concurrency: 8,
               fifo: false,
               poll_interval: 30_000,
               job_timeout: 300_000,
               heartbeat: nil
             ]

      assert Queues.prefix_match(queues, "other") == nil
    end

    test "the prefix must be a non-empty string, and no two entries may share one" do
      for prefix <- ["", :rtq_, nil] do
        assert_raise ArgumentError, ~r/:prefix must be a non-empty string/, fn ->
          Queues.parse!(rtq: [prefix: prefix])
        end
      end

      assert_raise ArgumentError, ~r/entries :a, :b share the prefix "rtq_"/, fn ->
        Queues.parse!(a: [prefix: "rtq_"], b: [prefix: "rtq_", concurrency: 2])
      end
    end

    test "a concurrency of 0 is a queue that is provisioned but never claimed" do
      queues = Queues.parse!(default: 0, mailers: [concurrency: 0])

      assert [
               default: [
                 concurrency: 0,
                 fifo: false,
                 poll_interval: nil,
                 job_timeout: nil,
                 heartbeat: nil
               ],
               mailers: _
             ] = queues.exact

      assert_raise ArgumentError, ~r/invalid queue entry :default/, fn ->
        Queues.parse!(default: -1)
      end
    end

    test "child_specs/0 runs the queues, and discovery only with a prefix entry" do
      with_config([queues: [default: 10], testing: nil], fn ->
        assert [opts] = for({LocalQueues, opts} <- PgQueue.child_specs(), do: opts)
        refute Discovery in child_ids(opts)
      end)

      with_config(
        [queues: [default: 10, rtq: [prefix: "rtq_", concurrency: 3]], testing: nil],
        fn ->
          specs = PgQueue.child_specs()

          # The initializer creates no queue for the prefix entry.
          assert {PgQueue.Initializer, queues: [:default]} in specs

          assert [opts] = for({LocalQueues, opts} <- specs, do: opts)
          assert opts[:scan_interval] == 30_000
          assert Discovery in child_ids(opts)
        end
      )
    end

    # So that a notifier that crashed restarts none of them under a host's
    # `:rest_for_one`, which would run the stopped ones again.
    test "child_specs/0 starts the queues before the notifier" do
      with_config([queues: [default: 10], notify: true, testing: nil], fn ->
        modules = for {module, _opts} <- PgQueue.child_specs(), do: module
        index = fn module -> Enum.find_index(modules, &(&1 == module)) end
        assert index.(LocalQueues) < index.(PgQueue.Notifier)
      end)
    end

    test "an entry's poll_interval overrides the global one" do
      config = [
        queues: [default: [concurrency: 1, poll_interval: 7_000], mailers: 2],
        poll_interval: 1_000,
        testing: nil
      ]

      with_config(config, fn ->
        assert configured_opt("default", :poll_interval) == 7_000
        assert configured_opt("mailers", :poll_interval) == 1_000
      end)
    end

    test "an entry's job_timeout is kept, and nil when the entry leaves it out" do
      queues =
        Queues.parse!(
          default: 10,
          mailers: [concurrency: 2],
          layouts: [concurrency: 2, job_timeout: 300_000],
          helpdesk: [concurrency: 1, job_timeout: :infinity],
          wf: [prefix: "wf_abc", concurrency: 2, job_timeout: 300_000],
          rtq: [prefix: "rtq_", concurrency: 2]
        )

      timeouts = for {queue, opts} <- queues.exact, into: %{}, do: {queue, opts[:job_timeout]}

      assert timeouts == %{default: nil, mailers: nil, layouts: 300_000, helpdesk: :infinity}
      assert Queues.prefix_match(queues, "wf_abc_1")[:job_timeout] == 300_000
      assert Queues.prefix_match(queues, "rtq_1")[:job_timeout] == nil
    end

    test "a job_timeout must be a positive integer or :infinity" do
      for timeout <- [0, -1, 1.5, "300000", :forever] do
        assert_raise ArgumentError,
                     ~r/invalid queue entry :layouts: :job_timeout must be a positive integer/,
                     fn -> Queues.parse!(layouts: [concurrency: 2, job_timeout: timeout]) end

        assert_raise ArgumentError, ~r/invalid queue entry :wf: :job_timeout/, fn ->
          Queues.parse!(wf: [prefix: "wf_", job_timeout: timeout])
        end
      end
    end

    test "an entry's job_timeout overrides the global one" do
      config = [
        queues: [layouts: [concurrency: 1, job_timeout: 300_000], mailers: 2],
        job_timeout: :infinity,
        testing: nil
      ]

      with_config(config, fn ->
        assert configured_opt("layouts", :job_timeout) == 300_000
        assert configured_opt("mailers", :job_timeout) == :infinity
      end)
    end
  end

  describe "PgQueue.Discovery" do
    setup do
      start_supervised!({Task.Supervisor, name: PgQueue.TaskSupervisor})
      start_supervised!({Registry, keys: :unique, name: PgQueue.Registry})

      :ok
    end

    test "starts each matching queue with the longest prefix's options" do
      Enum.each(~w(rtq_a rtq_big_b other_c), &Pgmq.create/1)

      start_discovery(
        rtq: [prefix: "rtq_", concurrency: 3],
        rtq_big: [prefix: "rtq_big_", concurrency: 7, poll_interval: 45_000]
      )

      assert running() == ["rtq_a", "rtq_big_b"]
      assert %{concurrency: 3, poll_interval: 60_000} = producer_state("rtq_a")
      assert %{concurrency: 7, poll_interval: 45_000} = producer_state("rtq_big_b")
    end

    test "starts a queue with its prefix entry's job_timeout, else the global one" do
      Enum.each(~w(rtq_a rtq_slow_b), &Pgmq.create/1)

      # discovery_opts/2 sets the global job_timeout to 60.
      start_discovery(
        rtq: [prefix: "rtq_", concurrency: 1],
        rtq_slow: [prefix: "rtq_slow_", concurrency: 1, job_timeout: 300_000]
      )

      assert %{job_timeout: 60} = producer_state("rtq_a")
      assert %{job_timeout: 300_000} = producer_state("rtq_slow_b")
    end

    test "creates the paused_queues table when it is missing, which every claim reads" do
      TestRepo.query!("DROP TABLE paused_queues")
      start_discovery(rtq: [prefix: "rtq_", concurrency: 1])

      assert %{rows: [[true]]} =
               TestRepo.query!("SELECT to_regclass('paused_queues') IS NOT NULL")
    end

    test "runs the jobs on a queue it started" do
      Pgmq.create("rtq_jobs")
      start_discovery(rtq: [prefix: "rtq_", concurrency: 1])

      with_testing_mode(:manual, fn ->
        PgQueue.insert(Echo.new(%{"n" => 1}, queue: "rtq_jobs"))
      end)

      send(producer("rtq_jobs"), :notify)
      assert_receive {:ran, "rtq_jobs", %{"n" => 1}}, 5_000

      # Acknowledged before the test ends: shutting the producer down kills a
      # job still running, and one killed holding the sandbox's connection
      # takes it down.
      assert eventually(fn -> producer_state("rtq_jobs").running == %{} end)
    end

    test "skips queues with an exact entry and names pgqueue cannot use" do
      Pgmq.create("rtq_exact")

      TestRepo.query!(
        "INSERT INTO pgmq.meta (queue_name, is_partitioned, is_unlogged) VALUES ('rtq-odd', false, false)"
      )

      start_discovery(rtq_exact: 1, rtq: [prefix: "rtq", concurrency: 1])

      # Run as configured, under the entry's own name, and only once.
      assert running() == [:rtq_exact]
    end

    test "stops the producer of a dropped queue and leaves the others running" do
      Enum.each(~w(rtq_keep rtq_drop), &Pgmq.create/1)
      discovery = start_discovery(rtq: [prefix: "rtq_", concurrency: 1])
      keep = producer("rtq_keep")

      Pgmq.drop("rtq_drop")
      rescan(discovery)

      # The registry forgets a stopped producer a moment after it is gone.
      assert eventually(fn -> running() == ["rtq_keep"] end)
      assert producer("rtq_keep") == keep
    end

    test "starts a created queue at once, without waiting for a scan" do
      discovery = start_discovery(rtq: [prefix: "rtq_", concurrency: 1])
      assert running() == []

      Pgmq.create("rtq_new")
      Discovery.queue_created("rtq_new")
      Discovery.queue_created("other_new")
      :sys.get_state(discovery)

      assert running() == ["rtq_new"]
    end

    # The notification outlives the queue: created and dropped in one
    # transaction, it is still delivered at commit.
    test "a queue dropped before it is started stays dropped" do
      notifier = start_supervised!({PgQueue.Notifier, queues: [], discovery: true})

      discovery =
        start_discovery([rtq: [prefix: "rtq_", concurrency: 1, fifo: true]], notify: true)

      Discovery.queue_created("rtq_gone")
      :sys.get_state(discovery)
      assert running() == []

      # Dropped between the scan that listed it and the notifier covering it.
      PgQueue.Notifier.add_queue("rtq_gone")
      state = :sys.get_state(notifier)

      refute Map.has_key?(state.channels, Pgmq.notify_channel("rtq_gone"))
      refute Pgmq.exists?("rtq_gone")
      refute "rtq_gone" in Pgmq.list_queues()
      assert Pgmq.create_fifo_index("rtq_gone", create: false) == :absent
    end

    test "a queue dropped and created again gets its insert trigger back" do
      triggers = fn ->
        TestRepo.query!(
          "SELECT count(*)::int FROM pg_trigger WHERE tgrelid = 'pgmq.q_rtq_again'::regclass AND NOT tgisinternal"
        ).rows
      end

      notifier = start_supervised!({PgQueue.Notifier, queues: [], discovery: true})
      Pgmq.create("rtq_again")
      discovery = start_discovery([rtq: [prefix: "rtq_", concurrency: 1]], notify: true)
      :sys.get_state(notifier)
      pid = producer("rtq_again")
      assert triggers.() == [[1]]

      # Before any scan sees it gone.
      Pgmq.drop("rtq_again")
      Pgmq.create("rtq_again")
      assert triggers.() == [[0]]

      Discovery.queue_created("rtq_again")
      :sys.get_state(discovery)
      :sys.get_state(notifier)

      assert triggers.() == [[1]]
      assert producer("rtq_again") == pid
    end

    test "starts its queues again as soon as the supervisor is back" do
      Enum.each(~w(rtq_one rtq_two), &Pgmq.create/1)

      start_discovery(rtq: [prefix: "rtq_", concurrency: 1])
      old = producer("rtq_one")

      # Idle first: a producer killed in the middle of a read would take the
      # sandbox connection with it. Then down the way a crash takes it: its
      # children shut down first.
      Enum.each(~w(rtq_one rtq_two), &producer_state/1)
      GenServer.stop(PgQueue.QueueSupervisor, :crash)

      # Well before the next scan, which is an hour away.
      assert eventually(fn ->
               running() == ["rtq_one", "rtq_two"] and producer("rtq_one") != old
             end)
    end

    # Crashing on every read would spend the queue's restart budget while the
    # database is away.
    test "a producer outlives a failing read" do
      opts = [queue: "rtq$unreadable", concurrency: 1, poll_interval: 60_000, job_timeout: 60]
      producer = start_supervised!({Producer, opts})

      send(producer, :notify)
      assert %{running: running} = :sys.get_state(producer)
      assert running == %{}
      assert Process.alive?(producer)
    end

    test "a restart starts no queue twice" do
      Pgmq.create("rtq_once")
      start_discovery(rtq: [prefix: "rtq_", concurrency: 1])
      pid = producer("rtq_once")

      # Takes discovery, started after it, down with it.
      manager = Process.whereis(QueueManager)
      GenServer.stop(manager, :crash)
      assert eventually(fn -> Process.whereis(QueueManager) not in [nil, manager] end)
      assert eventually(fn -> Process.whereis(Discovery) != nil end)
      :sys.get_state(Discovery)

      assert producer("rtq_once") == pid
      assert DynamicSupervisor.count_children(PgQueue.QueueSupervisor).active == 1
    end

    test "a queue that keeps crashing stops alone, and the next scan starts it again" do
      Enum.each(~w(rtq_ok rtq_bad), &Pgmq.create/1)
      discovery = start_discovery(rtq: [prefix: "rtq_", concurrency: 1])
      healthy = producer("rtq_ok")
      queue_supervisor = Process.whereis(PgQueue.QueueSupervisor)

      # One crash more than the queue's own supervisor restarts in 5 seconds.
      log = capture_log(fn -> for _crash <- 1..4, do: crash("rtq_bad") end)
      assert log =~ ~s(GenServer {PgQueue.Registry, {:producer, "rtq_bad"}} terminating)

      assert eventually(fn ->
               running() == ["rtq_ok"] and
                 DynamicSupervisor.count_children(queue_supervisor).active == 1
             end)

      assert producer("rtq_ok") == healthy
      assert Process.whereis(PgQueue.QueueSupervisor) == queue_supervisor

      rescan(discovery)
      assert running() == ["rtq_bad", "rtq_ok"]
    end

    test "a second producer for the same queue is refused" do
      Pgmq.create("rtq_dup")
      opts = [queue: "rtq_dup", concurrency: 1, poll_interval: 60_000, job_timeout: 60]
      pid = start_supervised!({Producer, opts})

      assert Producer.start_link(opts) == {:error, {:already_started, pid}}
    end

    test "with notify, the notifier covers a started queue until it is dropped" do
      # Connected before anything else, so the UNLISTEN below is really sent.
      notifier =
        start_supervised!({PgQueue.Notifier, queues: [], discovery: true, sync_connect: true})

      Pgmq.create("rtq_ping")
      discovery = start_discovery([rtq: [prefix: "rtq_", concurrency: 1]], notify: true)
      channel = Pgmq.notify_channel("rtq_ping")

      assert %{channels: %{^channel => "rtq_ping"}, listens: %{^channel => _ref}} =
               :sys.get_state(notifier)

      # The insert trigger that wakes the producer is on the new queue.
      assert %{rows: [[1]]} =
               TestRepo.query!(
                 "SELECT count(*)::int FROM pg_trigger WHERE tgrelid = 'pgmq.q_rtq_ping'::regclass AND NOT tgisinternal"
               )

      Pgmq.drop("rtq_ping")
      rescan(discovery)

      state = :sys.get_state(notifier)
      refute Map.has_key?(state.channels, channel)
      refute Map.has_key?(state.listens, channel)
      assert state.stale == %{}
    end

    # Postgrex sends an UNLISTEN even while it is reconnecting, which kills
    # the connection and the notifier linked to it.
    test "the notifier survives a queue stopping while its connection is down" do
      config = Application.get_env(:pgqueue, TestRepo)
      Application.put_env(:pgqueue, TestRepo, Keyword.put(config, :port, 1))

      notifier =
        try do
          notifier = start_supervised!({PgQueue.Notifier, queues: []})
          :sys.get_state(notifier)
          notifier
        after
          Application.put_env(:pgqueue, TestRepo, config)
        end

      Pgmq.create("rtq_down")
      channel = Pgmq.notify_channel("rtq_down")
      PgQueue.Notifier.add_queue("rtq_down")
      assert %{listens: %{^channel => ref}} = :sys.get_state(notifier)

      PgQueue.Notifier.remove_queue("rtq_down")
      state = :sys.get_state(notifier)

      assert Process.alive?(state.conn)
      assert state.stale == %{channel => ref}
      refute Map.has_key?(state.channels, channel)

      # The queue comes back: its LISTEN is taken up again, not doubled.
      PgQueue.Notifier.add_queue("rtq_down")
      assert %{listens: %{^channel => ^ref}, stale: stale} = :sys.get_state(notifier)
      assert stale == %{}
    end

    # What a database crash or a failover leaves behind: the triggers, and an
    # empty (unlogged) throttle table, so no insert notifies.
    test "the notifier enables a queue again when its throttle row is lost" do
      Pgmq.create("rtq_lost")
      notifier = start_supervised!({PgQueue.Notifier, queues: ["rtq_lost"]})
      :sys.get_state(notifier)
      assert Pgmq.notify_disabled(["rtq_lost", "rtq_missing"]) == []

      TestRepo.query!("DELETE FROM pgmq.notify_insert_throttle")
      assert Pgmq.notify_disabled(["rtq_lost", "rtq_missing"]) == ["rtq_lost"]

      {:ok, _owner} = Registry.register(PgQueue.Registry, {:producer, "rtq_lost"}, nil)
      send(notifier, :refresh)
      :sys.get_state(notifier)

      assert Pgmq.notify_disabled(["rtq_lost"]) == []
      assert_receive :notify
    end

    # A job sent before the queue's insert trigger and LISTEN were in place
    # notified nobody; the nudge makes the producer read it now rather than
    # at its next poll.
    test "the notifier wakes a queue's producer once it LISTENs on the queue" do
      Pgmq.create("rtq_nudge")
      notifier = start_supervised!({PgQueue.Notifier, queues: []})
      {:ok, _owner} = Registry.register(PgQueue.Registry, {:producer, "rtq_nudge"}, nil)

      PgQueue.Notifier.add_queue("rtq_nudge")
      :sys.get_state(notifier)

      assert_receive :notify
    end

    test "the notifier hands a created queue's name to discovery" do
      notifier = start_supervised!({PgQueue.Notifier, queues: [], discovery: true})
      discovery = start_discovery(rtq: [prefix: "rtq_", concurrency: 1])

      Pgmq.create("rtq_told")

      send(
        notifier,
        {:notification, self(), make_ref(), Pgmq.queue_created_channel(), "rtq_told"}
      )

      :sys.get_state(notifier)
      :sys.get_state(discovery)

      assert running() == ["rtq_told"]
    end

    test "the pruner trims the archive of a queue discovery started" do
      Pgmq.create("rtq_old")
      start_discovery(rtq: [prefix: "rtq_", concurrency: 1])

      {:ok, msg_id} = Pgmq.send("rtq_old", %{"x" => 1})
      Pgmq.archive("rtq_old", msg_id, "completed")
      TestRepo.query!("UPDATE pgmq.a_rtq_old SET archived_at = now() - interval '1 day'")

      pruner =
        start_supervised!({PgQueue.Pruner, queues: [], max_age: 60, interval: :timer.hours(1)})

      send(pruner, :prune)
      :sys.get_state(pruner)

      assert Pgmq.archived("rtq_old") == []
    end
  end

  describe "a queue dropped and created again under the same name" do
    # The new queue numbers its messages from 1 again, so a job still running
    # from the old one holds the msg_id of a message it never claimed.
    test "a job from the old queue does not acknowledge a new message" do
      Pgmq.create("rtq_reset")

      for outcome <- [{:ok, :ok}, {:cancel, "stop"}, {:snooze, 60}, {:error, "boom"}] do
        with_testing_mode(:manual, fn ->
          PgQueue.insert(Echo.new(%{"old" => true}, queue: "rtq_reset"))
        end)

        [message] = Pgmq.read("rtq_reset", 60, 1)
        old = PgQueue.decode("rtq_reset", message)

        Pgmq.drop("rtq_reset")
        Pgmq.create("rtq_reset")

        with_testing_mode(:manual, fn ->
          PgQueue.insert(Echo.new(%{"new" => true}, queue: "rtq_reset"))
        end)

        # Enqueued later: in the sandbox both share one transaction's now().
        TestRepo.query!(
          "UPDATE pgmq.q_rtq_reset SET enqueued_at = enqueued_at + interval '1 second'"
        )

        assert [%{msg_id: id, read_ct: 0, vt: vt}] = Pgmq.list("rtq_reset")
        assert id == old.id

        PgQueue.apply_result("rtq_reset", old, outcome)

        assert [%{msg_id: ^id, read_ct: 0, vt: ^vt}] = Pgmq.list("rtq_reset")
        assert Pgmq.archived("rtq_reset") == []

        Pgmq.drop("rtq_reset")
        Pgmq.create("rtq_reset")
      end
    end

    test "an outcome still reaches the message that was claimed" do
      Pgmq.create("rtq_same")

      with_testing_mode(:manual, fn ->
        PgQueue.insert(Echo.new(%{"n" => 1}, queue: "rtq_same"))
        PgQueue.insert(Echo.new(%{"n" => 2}, queue: "rtq_same", ack: :delete))
      end)

      [first, second] = Pgmq.read("rtq_same", 60, 2)
      assert PgQueue.execute("rtq_same", first) == :completed
      assert PgQueue.execute("rtq_same", second) == :completed

      assert Pgmq.list("rtq_same") == []

      assert [%{status: "completed", message: %{"args" => %{"n" => 1}}}] =
               Pgmq.archived("rtq_same")
    end
  end

  describe "PgQueue.Pgmq" do
    # Replacing the trigger takes the table's strongest lock, so a queue that
    # already has it is left alone.
    test "enable_notify/2 leaves an enabled queue's trigger in place" do
      trigger = fn ->
        TestRepo.query!(
          "SELECT oid FROM pg_trigger WHERE tgrelid = 'pgmq.q_rtq_enabled'::regclass AND NOT tgisinternal"
        ).rows
      end

      Pgmq.create("rtq_enabled")
      assert Pgmq.enable_notify("rtq_enabled", 250) == :ok
      assert [[oid]] = trigger.()

      assert Pgmq.enable_notify("rtq_enabled", 250) == :ok
      assert trigger.() == [[oid]]

      # A changed throttle, or a lost throttle row, installs it again.
      assert Pgmq.enable_notify("rtq_enabled", 100) == :ok
      assert [[replaced]] = trigger.()
      assert replaced != oid

      TestRepo.query!("DELETE FROM pgmq.notify_insert_throttle WHERE queue_name = 'rtq_enabled'")
      assert Pgmq.enable_notify("rtq_enabled", 100) == :ok
      assert [[restored]] = trigger.()
      assert restored != replaced
    end

    # A longer name would make a notify channel Postgrex refuses to LISTEN on.
    test "valid_name?/1 stops at pgmq's 47 characters" do
      assert Pgmq.valid_name?("q" <> String.duplicate("a", 46))
      refute Pgmq.valid_name?("q" <> String.duplicate("a", 47))
      refute Pgmq.valid_name?("")
      refute Pgmq.valid_name?("rtq-odd")
    end

    test "list_queues/0 names every queue" do
      Pgmq.create("rtq_listed")
      assert "rtq_listed" in Pgmq.list_queues()
    end

    # Outside the sandbox, since a notification is only delivered on commit.
    test "create/1 announces the queue when its transaction commits" do
      channel = Pgmq.queue_created_channel()

      {:ok, conn} =
        TestRepo.config()
        |> Keyword.take([:hostname, :port, :database, :username, :password])
        |> Keyword.put(:sync_connect, true)
        |> Postgrex.Notifications.start_link()

      {:ok, _ref} = Postgrex.Notifications.listen(conn, channel)

      try do
        Ecto.Adapters.SQL.Sandbox.unboxed_run(TestRepo, fn -> Pgmq.create("rtq_announced") end)
        assert_receive {:notification, ^conn, _ref, ^channel, "rtq_announced"}, 5_000
      after
        Ecto.Adapters.SQL.Sandbox.unboxed_run(TestRepo, fn -> Pgmq.drop("rtq_announced") end)
        GenServer.stop(conn)
      end
    end
  end

  # --- helpers ------------------------------------------------------------

  defp start_discovery(entries, opts \\ []) do
    start_supervised!({LocalQueues, discovery_opts(entries, opts)})

    # The first scan runs in handle_continue, before this call is served.
    :sys.get_state(Discovery)
    Process.whereis(Discovery)
  end

  defp child_ids(opts) do
    {:ok, {_flags, children}} = LocalQueues.init(opts)
    :ets.delete(QueueManager)
    Enum.map(children, & &1.id)
  end

  # What the producer of a queue in the config is started with.
  defp configured_opt(name, key) do
    [opts] = for({LocalQueues, opts} <- PgQueue.child_specs(), do: opts)
    QueueManager.producer_opts(Map.new(opts), name)[key]
  end

  defp discovery_opts(entries, opts) do
    [
      queues: Queues.parse!(entries),
      scan_interval: :timer.hours(1),
      poll_interval: 60_000,
      job_timeout: 60,
      notify: Keyword.get(opts, :notify, false)
    ]
  end

  defp rescan(discovery) do
    send(discovery, :scan)
    :sys.get_state(discovery)
  end

  defp running, do: Enum.sort(Producer.running_queues())

  defp eventually(fun, attempts \\ 100) do
    cond do
      fun.() -> true
      attempts == 0 -> false
      true -> Process.sleep(20) && eventually(fun, attempts - 1)
    end
  end

  defp producer(queue) do
    [{pid, _value}] = Registry.lookup(PgQueue.Registry, {:producer, queue})
    pid
  end

  defp producer_state(queue), do: :sys.get_state(producer(queue))

  # Crashes `queue`'s producer the way a bug would, once its supervisor has
  # started it again after the last crash. It crashes between two reads: a
  # producer killed in the middle of one would take the sandbox connection
  # with it.
  defp crash(queue) do
    assert eventually(fn -> live_producer(queue) != nil end)
    pid = live_producer(queue)
    ref = Process.monitor(pid)
    :sys.replace_state(pid, fn _state -> :corrupt end)
    send(pid, :poll)
    assert_receive {:DOWN, ^ref, :process, ^pid, _reason}
  end

  # A crashed producer's registry entry outlives it for a moment.
  defp live_producer(queue) do
    case Registry.lookup(PgQueue.Registry, {:producer, queue}) do
      [{pid, _value}] -> if Process.alive?(pid), do: pid
      [] -> nil
    end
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
end

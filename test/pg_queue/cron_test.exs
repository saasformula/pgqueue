defmodule PgQueue.CronTest.Tick do
  @moduledoc false
  use PgQueue.Worker, queue: :cron_ticks

  @impl true
  def perform(job) do
    if pid = Process.whereis(:pgqueue_cron_test), do: send(pid, {:ran, job.args})
    if job.args["result"] == "error", do: {:error, :boom}, else: :ok
  end
end

defmodule PgQueue.CronTest.Bounded do
  @moduledoc false
  # A worker whose own callbacks its cron jobs must follow.
  use PgQueue.Worker, queue: :cron_ticks, max_attempts: 2

  @impl true
  def perform(%PgQueue.Job{args: %{"sleep" => ms}}) do
    Process.sleep(ms)
    :ok
  end

  def perform(_job), do: {:error, :boom}

  @impl true
  def timeout(_job), do: 50

  @impl true
  def backoff(_job), do: 600

  @impl true
  def on_discard(job, _reason) do
    if pid = Process.whereis(:pgqueue_cron_test), do: send(pid, {:discarded, job.args})
  end
end

defmodule PgQueue.CronTest do
  @moduledoc """
  Covers `PgQueue.Cron`: which entries a minute enqueues, that a minute is
  enqueued once however many schedulers run it, that its job is the entry's
  worker's own (so the worker's callbacks apply), that a failed enqueue
  leaves the minute to be claimed again, how entries are checked, and that
  jobs an earlier version enqueued still run each minute once. `fire/2` runs
  one minute the way the scheduler's timer does.
  """
  use PgQueue.QueueCase, async: false

  @moduletag :capture_log

  import PgQueue.Testing, only: [with_testing_mode: 2, all_enqueued: 1]

  alias PgQueue.Config
  alias PgQueue.Cron
  alias PgQueue.Cron.Worker, as: CronWorker
  alias PgQueue.CronTest.{Bounded, Tick}
  alias PgQueue.Pgmq

  @queue :cron_ticks
  @tick ~U[2026-12-07 12:05:00Z]

  setup do
    Pgmq.create(@queue)
    :ok
  end

  defp fire(tick, crontab),
    do: with_testing_mode(:manual, fn -> Cron.fire(tick, crontab: crontab) end)

  defp drain(queue \\ @queue), do: PgQueue.drain_queue(queue)

  # The builtin job an earlier version's scheduler enqueued, on every node,
  # for the entry `{"* * * * *", Tick}` and `tick`.
  defp enqueue_legacy(tick) do
    args = %{
      "name" => "PgQueue.CronTest.Tick * * * * *",
      "worker" => "PgQueue.CronTest.Tick",
      "args" => %{},
      "tick" => DateTime.to_iso8601(tick)
    }

    {:ok, job} =
      with_testing_mode(:manual, fn -> PgQueue.insert(CronWorker.new(args, queue: @queue)) end)

    job
  end

  describe "a minute" do
    test "enqueues the entry's own job for each entry due then, marked as a cron job" do
      assert [%PgQueue.Job{worker: Tick, queue: @queue} = job] =
               fire(@tick, [{"*/5 * * * *", Tick}, {"0 * * * *", Tick}])

      assert job.args == %{}
      assert job.meta == %{"cron" => true, "cron_expr" => "*/5 * * * *"}
      assert [%PgQueue.Job{worker: Tick, meta: %{"cron" => true}}] = all_enqueued(@queue)
    end

    test "enqueues nothing when no entry is due" do
      assert fire(@tick, [{"0 * * * *", Tick}]) == []
      assert all_enqueued(@queue) == []
    end

    test "shapes the job from the entry's args and options" do
      Pgmq.create(:cron_other)

      entry =
        {"* * * * *", Tick,
         args: %{n: 1}, queue: :cron_other, max_attempts: 3, meta: %{source: "test"}, ack: :delete}

      assert [job] = fire(@tick, [entry])
      assert %{worker: Tick, queue: :cron_other, max_attempts: 3, ack: :delete} = job
      assert job.args == %{"n" => 1}
      assert job.meta == %{"cron" => true, "cron_expr" => "* * * * *", "source" => "test"}
    end

    test "reads the expressions in the configured time zone" do
      # No time zone database here: Etc/UTC is the zone it can read.
      assert [_job] =
               with_testing_mode(:manual, fn ->
                 Cron.fire(@tick, crontab: [{"5 12 * * *", Tick}], timezone: "Etc/UTC")
               end)
    end

    test "its job runs the entry's worker with the entry's args" do
      Process.register(self(), :pgqueue_cron_test)
      fire(@tick, [{"* * * * *", Tick, args: %{n: 1}}])
      drain()
      assert_received {:ran, %{"n" => 1}}
    end
  end

  describe "once per minute" do
    setup do
      Process.register(self(), :pgqueue_cron_test)
      :ok
    end

    test "schedulers on several nodes enqueue a minute once" do
      crontab = [{"* * * * *", Tick}]

      # three nodes' schedulers
      assert [_job] = fire(@tick, crontab)
      assert fire(@tick, crontab) == []
      assert fire(@tick, crontab) == []
      drain()
      assert_received {:ran, _}
      refute_received {:ran, _}

      assert [_job] = fire(DateTime.add(@tick, 60), crontab)
    end

    test "an earlier minute is not enqueued once a later one has been" do
      crontab = [{"* * * * *", Tick}]
      assert [_job] = fire(@tick, crontab)
      assert fire(DateTime.add(@tick, -60), crontab) == []
    end

    test "records the minute and the message enqueued for it" do
      [job] = fire(@tick, [{"* * * * *", Tick}])

      assert %{rows: [[fired_at, claimed_by]]} =
               TestRepo.query!("SELECT fired_at, claimed_by FROM cron_logs WHERE name = $1", [
                 "PgQueue.CronTest.Tick * * * * *"
               ])

      assert DateTime.compare(fired_at, @tick) == :eq
      assert claimed_by == "cron_ticks:#{job.id}"
    end

    test "entries that differ in their args run apart" do
      fire(@tick, [{"* * * * *", Tick, args: %{n: 1}}, {"* * * * *", Tick, args: %{n: 2}}])
      drain()
      assert_received {:ran, %{"n" => 1}}
      assert_received {:ran, %{"n" => 2}}
    end

    test "a failed enqueue does not stop the other entries, and gives its minute back" do
      crontab = [{"* * * * *", Tick, queue: :cron_missing}, {"* * * * *", Tick, args: %{n: 2}}]
      assert [%{queue: @queue}] = fire(@tick, crontab)

      Pgmq.create(:cron_missing)
      assert [%{queue: :cron_missing}] = fire(@tick, crontab)
    end
  end

  describe "the entry's worker" do
    setup do
      Process.register(self(), :pgqueue_cron_test)
      :ok
    end

    test "bounds a run with its timeout/1" do
      [job] = fire(@tick, [{"* * * * *", Bounded, args: %{sleep: 1_000}}])
      assert {:error, {:timeout, 50}} = PgQueue.run_job(job)
    end

    test "retries a failed run after its backoff/1, then discards it through its on_discard/2" do
      fire(@tick, [{"* * * * *", Bounded}])
      assert %{retried: 1} = drain()
      assert [%{vt: vt}] = Pgmq.list(@queue)
      assert DateTime.diff(vt, DateTime.utc_now()) in 590..600

      assert %{discarded: 1} = PgQueue.drain_queue(@queue, with_scheduled: true)
      assert_received {:discarded, %{}}
    end

    test "retries a run even once a later minute is enqueued" do
      crontab = [{"* * * * *", Tick, args: %{result: "error"}, max_attempts: 2}]
      fire(@tick, crontab)
      assert %{retried: 1} = drain()
      assert [_job] = fire(DateTime.add(@tick, 60), crontab)

      # the first minute's retry runs and fails for good, as the next minute's job does
      assert %{discarded: 2, completed: 0} = PgQueue.drain_queue(@queue, with_scheduled: true)
    end
  end

  describe "jobs an earlier version enqueued" do
    setup do
      Process.register(self(), :pgqueue_cron_test)
      :ok
    end

    test "run their entry once per minute" do
      enqueue_legacy(@tick)
      enqueue_legacy(@tick)
      assert %{completed: 2} = drain()
      assert_received {:ran, _}
      refute_received {:ran, _}
    end

    test "share each minute with the scheduler, which runs once between them" do
      crontab = [{"* * * * *", Tick}]

      # the scheduler takes the minute first
      assert [_job] = fire(@tick, crontab)
      enqueue_legacy(@tick)
      drain()
      assert_received {:ran, _}
      refute_received {:ran, _}

      # an earlier version's job takes it first
      next = DateTime.add(@tick, 60)
      enqueue_legacy(next)
      drain()
      assert_received {:ran, _}
      assert fire(next, crontab) == []
    end
  end

  describe "start_link/1" do
    test "raises for an invalid entry" do
      for {crontab, message} <- [
            {[{"* * *", Tick}], ~r/invalid cron expression/},
            {[{"* * * * *", Enum}], ~r/Enum is not a PgQueue.Worker/},
            {[{"* * * * *", Tick, priority: 1}], ~r/invalid options/},
            {[{"* * * * *", Tick, args: [n: 1]}], ~r/invalid options/},
            {[{"* * * * *", Tick}, {"* * * * *", Tick, queue: :other}],
             ~r/duplicate crontab entry/},
            {[{Tick, "* * * * *"}], ~r/invalid crontab entry/}
          ] do
        assert_raise ArgumentError, message, fn -> Cron.start_link(crontab: crontab) end
      end
    end

    test "raises for a time zone it cannot read" do
      assert_raise ArgumentError, ~r/time zone database/, fn ->
        Cron.start_link(crontab: [{"* * * * *", Tick}], timezone: "America/Sao_Paulo")
      end
    end

    test "does not start under a testing mode" do
      assert Cron.start_link(crontab: [{"* * * * *", Tick}]) == :ignore

      assert with_testing_mode(:manual, fn -> Cron.start_link(crontab: [{"* * * * *", Tick}]) end) ==
               :ignore
    end

    test "waits for the next whole minute" do
      without_testing_mode()
      before = DateTime.utc_now()

      pid = start_supervised!({Cron, name: :cron_test, crontab: [{"* * * * *", Tick}]})
      %{next_tick: next_tick} = :sys.get_state(pid)

      assert %{second: 0, microsecond: {0, 0}} = next_tick
      assert DateTime.diff(next_tick, before, :millisecond) in 1..60_000
    end
  end

  describe "child_specs/0" do
    test "starts a scheduler for the configured crontab" do
      without_testing_mode()
      put_config(db_worker_logs: false)
      refute Enum.any?(PgQueue.child_specs(), &match?({Cron, _}, &1))

      put_config(crontab: [{"* * * * *", Tick}])

      assert {Cron, crontab: [{"* * * * *", Tick}], timezone: "Etc/UTC"} in PgQueue.child_specs()
    end
  end

  describe "worker_logs upkeep" do
    test "is scheduled on the 14th on a scheduler of its own unless worker_logs is off" do
      without_testing_mode()
      put_config(worker_logs_queue: :maint)

      assert {Cron,
              name: PgQueue.WorkerLog.Cron,
              crontab: [{"0 3 14 * *", PgQueue.WorkerLog.Maintenance, queue: :maint}]} in PgQueue.child_specs()

      put_config(db_worker_logs: false)

      refute Enum.any?(
               PgQueue.child_specs(),
               &match?({Cron, [{:name, PgQueue.WorkerLog.Cron} | _]}, &1)
             )
    end

    test "drops past months and keeps this and next year's partitions" do
      alias PgQueue.WorkerLog
      WorkerLog.create_monthly_partitions(TestRepo, 2031, [1])
      dropped = WorkerLog.Maintenance.run(~D[2032-02-14], TestRepo)
      assert "worker_logs_2031_01" in dropped
      parts = WorkerLog.partitions(TestRepo)
      refute Enum.any?(parts, &(&1 < "worker_logs_2032_02"))
      assert "worker_logs_2032_02" in parts and "worker_logs_2033_12" in parts
    end
  end

  defp without_testing_mode, do: put_config(testing: nil)

  defp put_config(settings) do
    previous = Application.get_env(:pgqueue, PgQueue)
    on_exit(fn -> Application.put_env(:pgqueue, PgQueue, previous) end)
    Application.put_env(:pgqueue, PgQueue, Keyword.merge(Config.all(), settings))
  end
end

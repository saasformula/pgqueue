defmodule PgQueue.CronTest.Tick do
  @moduledoc false
  use PgQueue.Worker, queue: :cron_ticks

  @impl true
  def perform(_job), do: :ok
end

defmodule PgQueue.CronTest do
  @moduledoc """
  Covers `PgQueue.Cron`: which entries a minute enqueues, that a minute is
  enqueued once however many schedulers run it, that a failed enqueue leaves
  the minute to be claimed again, and how entries are checked. `fire/2` runs
  one minute the way the scheduler's timer does.
  """
  use PgQueue.QueueCase, async: false

  @moduletag :capture_log

  import PgQueue.Testing, only: [with_testing_mode: 2, all_enqueued: 1]

  alias PgQueue.Config
  alias PgQueue.Cron
  alias PgQueue.CronTest.Tick
  alias PgQueue.Pgmq

  @queue :cron_ticks
  @tick ~U[2026-12-07 12:05:00Z]

  setup do
    Pgmq.create(@queue)
    :ok
  end

  defp fire(tick, crontab),
    do: with_testing_mode(:manual, fn -> Cron.fire(tick, crontab: crontab) end)

  describe "a minute" do
    test "enqueues the entries due then, marked as cron jobs" do
      assert [%PgQueue.Job{worker: Tick, queue: @queue} = job] =
               fire(@tick, [{"*/5 * * * *", Tick}, {"0 * * * *", Tick}])

      assert job.meta == %{"cron" => true, "cron_expr" => "*/5 * * * *"}
      assert [%PgQueue.Job{worker: Tick}] = all_enqueued(@queue)
    end

    test "enqueues nothing when no entry is due" do
      assert fire(@tick, [{"0 * * * *", Tick}]) == []
      assert all_enqueued(@queue) == []
    end

    test "builds the job from the entry's args and options" do
      Pgmq.create(:cron_other)

      entry =
        {"* * * * *", Tick,
         args: %{n: 1}, queue: :cron_other, max_attempts: 3, meta: %{source: "test"}, ack: :delete}

      assert [job] = fire(@tick, [entry])
      assert %{queue: :cron_other, args: %{"n" => 1}, max_attempts: 3, ack: :delete} = job
      assert job.meta == %{"cron" => true, "cron_expr" => "* * * * *", "source" => "test"}
      assert [%{args: %{"n" => 1}}] = all_enqueued(:cron_other)
    end

    test "reads the expressions in the configured time zone" do
      # No time zone database here: Etc/UTC is the zone it can read.
      assert [_job] =
               with_testing_mode(:manual, fn ->
                 Cron.fire(@tick, crontab: [{"5 12 * * *", Tick}], timezone: "Etc/UTC")
               end)
    end
  end

  describe "once per minute" do
    test "a minute already enqueued is not enqueued again" do
      crontab = [{"* * * * *", Tick}]

      assert [_job] = fire(@tick, crontab)
      assert fire(@tick, crontab) == []
      assert length(all_enqueued(@queue)) == 1

      assert [_job] = fire(DateTime.add(@tick, 60), crontab)
      assert length(all_enqueued(@queue)) == 2
    end

    test "a scheduler whose clock is behind does not enqueue an earlier minute" do
      crontab = [{"* * * * *", Tick}]

      assert [_job] = fire(@tick, crontab)
      assert fire(DateTime.add(@tick, -60), crontab) == []
    end

    test "entries that differ in their args are enqueued apart" do
      assert [_one, _other] =
               fire(@tick, [
                 {"* * * * *", Tick, args: %{n: 1}},
                 {"* * * * *", Tick, args: %{n: 2}}
               ])
    end

    test "a failed enqueue leaves its minute to be claimed again, and the others go ahead" do
      crontab = [{"* * * * *", Tick, queue: :cron_later}, {"* * * * *", Tick, args: %{n: 2}}]

      assert [%{queue: @queue}] = fire(@tick, crontab)

      Pgmq.create(:cron_later)
      assert [%{queue: :cron_later}] = fire(@tick, crontab)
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

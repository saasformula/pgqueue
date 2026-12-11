defmodule PgQueue.Web.QueuesAndCronsTest do
  use PgQueue.Web.DataCase

  alias PgQueue.Web.Crons
  alias PgQueue.Web.Queues

  describe "Queues.list/0" do
    test "names each queue's kind, config and counts" do
      Pgmq.create("wf_flow_1")
      Pgmq.create("stray")
      enqueue()
      enqueue(%{}, queue: "wf_flow_1")

      queues = Map.new(Queues.list(), &{&1.name, &1})

      assert %{kind: :configured, concurrency: 4, fifo: false, nodes: [], paused: nil} =
               queues["web_default"]

      assert %{kind: :configured, concurrency: 1, fifo: true} = queues["web_fifo"]
      assert %{kind: :discovered, concurrency: 2} = queues["wf_flow_1"]
      assert %{kind: :unmanaged, concurrency: nil, job_timeout: nil} = queues["stray"]
      assert queues["web_default"].counts["available"] == 1
      assert queues["wf_flow_1"].counts["available"] == 1
      assert Enum.map(Queues.list(), & &1.name) == Enum.sort(Map.keys(queues))
    end

    test "a configured queue not created yet is listed, and the others still counted" do
      TestRepo.query!("SELECT pgmq.drop_queue('web_fifo')")
      enqueue()

      queues = Map.new(Queues.list(), &{&1.name, &1})
      assert %{kind: :configured, counts: %{"available" => 0}} = queues["web_fifo"]
      assert queues["web_default"].counts["available"] == 1
    end

    test "pausing needs a pgqueue that can pause" do
      if Queues.pausable?() do
        assert :ok = Queues.pause("web_default")
        assert %{paused: true} = Enum.find(Queues.list(), &(&1.name == "web_default"))
        assert :ok = Queues.resume("web_default")
      else
        assert {:error, :unsupported} = Queues.pause("web_default")
        assert {:error, :unsupported} = Queues.resume("web_default")
      end
    end
  end

  describe "Crons" do
    test "lists the crontab with its last enqueue and next run" do
      now = ~U[2026-12-11 10:02:30Z]

      TestRepo.query!(
        "INSERT INTO cron_enqueuing (name, fired_at) VALUES ($1, $2), ($3, $2)",
        ["PgQueue.Web.TestWorker */5 * * * *", ~U[2026-12-11 10:00:00Z], "MyLib.Sync @hourly"]
      )

      assert [every_five, nightly] = entries = Crons.list(now)

      assert %{
               schedule: "*/5 * * * *",
               worker: "PgQueue.Web.TestWorker",
               queue: "web_default",
               last_enqueued_at: ~U[2026-12-11 10:00:00.000000Z],
               next_at: ~U[2026-12-11 10:05:00Z]
             } = every_five

      assert %{
               schedule: "0 3 * * *",
               args: %{"report" => "daily"},
               queue: "web_fifo",
               last_enqueued_at: nil,
               next_at: ~U[2026-12-12 03:00:00Z]
             } = nightly

      assert nightly.name =~ ~r/^PgQueue.Web.TestWorker 0 3 \* \* \* \d+$/
      assert [{"MyLib.Sync @hourly", _fired_at}] = Crons.others(entries)
      assert Crons.timezone() == "Etc/UTC"
    end
  end
end

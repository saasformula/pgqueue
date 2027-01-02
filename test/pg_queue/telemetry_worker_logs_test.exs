defmodule PgQueue.TelemetryTest.Worker do
  @moduledoc false
  use PgQueue.Worker, queue: :telemetry, max_attempts: 3

  @impl true
  def perform(%PgQueue.Job{args: %{"outcome" => outcome}}) do
    case outcome do
      "ok" -> :ok
      "ok_value" -> {:ok, 1}
      "error" -> {:error, {:smtp_rejected, "jane@example.com"}}
      "error_atom" -> {:error, :timeout}
      "cancel" -> {:cancel, :gone}
      "discard" -> {:discard, "secret jane@example.com"}
      "bare_discard" -> :discard
      "snooze" -> {:snooze, 30}
      "raise" -> raise ArgumentError, "bad phone +55 11 99999-0000"
      "throw" -> throw(:oops)
      "rollback" -> rollback()
    end
  end

  # Opens a transaction, writes, and fails it: the log row must survive.
  defp rollback do
    PgQueue.TestRepo.transact(fn ->
      PgQueue.TestRepo.query!("SELECT 1")
      {:error, :rolled_back}
    end)
  end
end

defmodule PgQueue.TelemetryWorkerLogsTest do
  @moduledoc """
  The `[:pgqueue, :job, ...]` telemetry events and the `worker_logs` table.
  """
  use PgQueue.QueueCase, async: false

  @moduletag :capture_log

  alias PgQueue.Job
  alias PgQueue.TelemetryTest.Worker

  @events [[:pgqueue, :job, :start], [:pgqueue, :job, :stop], [:pgqueue, :job, :exception]]

  setup do
    id = "pgqueue-telemetry-#{System.unique_integer()}"
    parent = self()

    :telemetry.attach_many(
      id,
      @events,
      fn event, measurements, metadata, _ ->
        send(parent, {:event, event, measurements, metadata})
      end,
      nil
    )

    on_exit(fn -> :telemetry.detach(id) end)
    :ok
  end

  defp run(outcome, extra_args \\ %{}) do
    job = %Job{
      id: 42,
      queue: :telemetry,
      worker: Worker,
      args: Map.merge(%{"outcome" => outcome}, extra_args),
      max_attempts: 3,
      attempt: 2
    }

    {job, PgQueue.run_job(job)}
  end

  defp rows do
    %{rows: rows, columns: cols} =
      TestRepo.query!("SELECT * FROM worker_logs ORDER BY id")

    Enum.map(rows, &Map.new(Enum.zip(cols, &1)))
  end

  describe "telemetry" do
    for {outcome, kind, state} <- [
          {"ok", :ok, :success},
          {"ok_value", :ok, :success},
          {"error", :error, :failure},
          {"cancel", :cancel, :cancelled},
          {"discard", :cancel, :cancelled},
          {"snooze", :snooze, :snoozed}
        ] do
      test "start and stop for #{outcome}" do
        {job, _} = run(unquote(outcome))

        assert_receive {:event, [:pgqueue, :job, :start], %{system_time: _},
                        %{job: ^job, worker: Worker, queue: :telemetry, attempt: 2}}

        assert_receive {:event, [:pgqueue, :job, :stop], %{duration: d}, metadata}
        assert is_integer(d) and d >= 0
        assert metadata.job == job
        assert metadata.result_kind == unquote(kind)
        assert metadata.state == unquote(state)
        assert metadata.result != nil
        refute_received {:event, [:pgqueue, :job, :exception], _, _}
      end
    end

    test "exception on a raise, no stop" do
      {job, outcome} = run("raise")
      assert {:error, {:exception, %ArgumentError{}}} = outcome

      assert_receive {:event, [:pgqueue, :job, :start], _, _}
      assert_receive {:event, [:pgqueue, :job, :exception], %{duration: _}, metadata}
      assert %{job: ^job, kind: :error, reason: %ArgumentError{}, stacktrace: [_ | _]} = metadata
      refute_received {:event, [:pgqueue, :job, :stop], _, _}
    end

    test "exception on a throw" do
      run("throw")
      assert_receive {:event, [:pgqueue, :job, :exception], _, %{kind: :throw, reason: :oops}}
    end
  end

  describe "a deprecated discard return" do
    test "cancels the job, with a warning" do
      for {outcome, reason} <- [
            {"discard", "secret jane@example.com"},
            {"bare_discard", :discarded}
          ] do
        log =
          ExUnit.CaptureLog.capture_log(fn ->
            assert {_job, {:cancel, ^reason}} = run(outcome)
          end)

        assert log =~ "Return {:cancel, reason} instead"
        refute log =~ "jane"
      end
    end
  end

  describe "worker_logs" do
    test "no row for :ok and {:ok, _}" do
      run("ok")
      run("ok_value")
      assert rows() == []
    end

    test "a row for each non-ok result, with only names" do
      for o <- ~w(error error_atom cancel discard snooze raise throw),
          do: run(o, %{"tenant_code" => "acme", "email" => "jane@example.com"})

      got = Enum.map(rows(), &{&1["result_kind"], &1["error_kind"]})

      assert got == [
               {"error", "smtp_rejected"},
               {"error", "timeout"},
               {"cancel", "gone"},
               {"cancel", nil},
               {"snooze", nil},
               {"exception", "ArgumentError"},
               {"exception", "throw"}
             ]

      for row <- rows() do
        assert %{
                 "msg_id" => 42,
                 "worker" => "PgQueue.TelemetryTest.Worker",
                 "queue" => "telemetry",
                 "attempt" => 2,
                 "tenant_code" => "acme"
               } = row

        dump = inspect(row)
        refute dump =~ "jane"
        refute dump =~ "99999"
        refute dump =~ "secret"
      end

      columns = rows() |> hd() |> Map.keys() |> Enum.sort()

      assert columns ==
               ~w(attempt error_kind id inserted_at msg_id queue result_kind tenant_code worker)
    end

    test "the row survives the job's own rolled-back transaction" do
      run("rollback")
      assert [%{"result_kind" => "error", "error_kind" => "rolled_back"}] = rows()
    end

    test "nothing written with db_worker_logs: false" do
      env = Application.get_env(:pgqueue, PgQueue)
      Application.put_env(:pgqueue, PgQueue, Keyword.put(env, :db_worker_logs, false))
      on_exit(fn -> Application.put_env(:pgqueue, PgQueue, env) end)

      run("error")
      run("raise")
      assert rows() == []
      # telemetry stays on
      assert_receive {:event, [:pgqueue, :job, :exception], _, _}
    end

    test "monthly partitions are created per year and past months dropped" do
      alias PgQueue.WorkerLog
      :ok = WorkerLog.create_monthly_partitions(TestRepo, 2031)
      parts = WorkerLog.partitions(TestRepo)

      assert Enum.all?(
               1..12,
               &((WorkerLog.table() <> "_2031_" <> String.pad_leading("#{&1}", 2, "0")) in parts)
             )

      TestRepo.query!(
        "INSERT INTO worker_logs (worker, queue, result_kind, inserted_at) " <>
          "VALUES ('W', 'q', 'error', '2031-01-20 10:00:00+00')"
      )

      dropped = WorkerLog.drop_partitions_before(TestRepo, ~D[2031-02-14])
      assert "worker_logs_2031_01" in dropped
      parts = WorkerLog.partitions(TestRepo)
      refute Enum.any?(parts, &(&1 < "worker_logs_2031_02"))
      assert "worker_logs_2031_02" in parts
      assert rows() == []
    end
  end
end

defmodule PgQueue.PgmqSnoozeTest do
  @moduledoc """
  Covers `PgQueue.Pgmq.snooze/4`: a snoozed message is rescheduled and gets
  back the attempt its claim took, both or neither.
  """
  use PgQueue.QueueCase, async: false

  alias PgQueue.Pgmq

  @queue :snoozes

  setup do
    Pgmq.create(@queue)
    {:ok, msg_id} = Pgmq.send(@queue, %{"n" => 1})
    {:ok, msg_id: msg_id}
  end

  test "never uses up an attempt, even when its caller is killed", %{msg_id: msg_id} do
    for matched_by <- [[], [:enqueued_at]] do
      Pgmq.make_all_visible(@queue)
      [%{msg_id: ^msg_id, read_ct: 1} = claimed] = Pgmq.read(@queue, 0, 1)
      opts = claimed |> Map.take(matched_by) |> Map.to_list()

      # As when a node shuts down: the job's process dies as soon as the
      # message is rescheduled, before it can run anything else.
      kill_after_query("set_vt", fn -> Pgmq.snooze(@queue, msg_id, 60, opts) end)

      assert [%{msg_id: ^msg_id, read_ct: 0} = snoozed] = Pgmq.list(@queue)
      assert_in_delta DateTime.diff(snoozed.vt, DateTime.utc_now()), 60, 5
    end
  end

  test "takes back one attempt, and never goes below none", %{msg_id: msg_id} do
    for _ <- 1..3, do: [_] = Pgmq.read(@queue, 0, 1)

    for read_ct <- [2, 1, 0, 0] do
      assert Pgmq.snooze(@queue, msg_id, 0) == :ok
      assert [%{msg_id: ^msg_id, read_ct: ^read_ct}] = Pgmq.list(@queue)
    end
  end

  test "changes nothing but the message's vt and read_ct", %{msg_id: msg_id} do
    {:ok, _other} = Pgmq.send(@queue, %{"n" => 2}, group: "g")
    [_, _] = Pgmq.read(@queue, 30, 2)
    [before, other] = Pgmq.list(@queue)

    assert Pgmq.snooze(@queue, msg_id, 60) == :ok

    assert [snoozed, ^other] = Pgmq.list(@queue)
    assert Map.drop(snoozed, [:vt, :read_ct]) == Map.drop(before, [:vt, :read_ct])
  end

  test "given :enqueued_at, touches only the message enqueued then", %{msg_id: msg_id} do
    [%{enqueued_at: enqueued_at}] = Pgmq.read(@queue, 30, 1)
    [claimed] = Pgmq.list(@queue)

    other = DateTime.add(enqueued_at, -1)
    assert Pgmq.snooze(@queue, msg_id, 60, enqueued_at: other) == :ok
    assert Pgmq.list(@queue) == [claimed]

    assert Pgmq.snooze(@queue, msg_id, 60, enqueued_at: enqueued_at) == :ok
    assert [%{read_ct: 0}] = Pgmq.list(@queue)
  end

  test "is :ok for a message that is gone", %{msg_id: msg_id} do
    [%{enqueued_at: enqueued_at}] = Pgmq.list(@queue)
    true = Pgmq.delete(@queue, msg_id)

    assert Pgmq.snooze(@queue, msg_id, 60) == :ok
    assert Pgmq.snooze(@queue, msg_id, 60, enqueued_at: enqueued_at) == :ok
    assert Pgmq.list(@queue) == []
  end

  test "raises on a missing queue" do
    for opts <- [[], [enqueued_at: DateTime.utc_now()]] do
      assert_raise Postgrex.Error, ~r/undefined_table/, fn ->
        Pgmq.snooze(:snoozes_missing, 1, 60, opts)
      end
    end
  end

  # Runs `fun` in a process of its own, killed as soon as a query whose text
  # includes `text` has run.
  defp kill_after_query(text, fun) do
    {pid, monitor} = spawn_monitor(fn -> receive(do: (:go -> fun.())) end)

    :telemetry.attach(
      __MODULE__,
      [:pg_queue, :test_repo, :query],
      fn _event, _measurements, %{query: query}, _config ->
        if self() == pid and query =~ text, do: Process.exit(pid, :kill)
      end,
      nil
    )

    send(pid, :go)
    assert_receive {:DOWN, ^monitor, :process, ^pid, :killed}, 1_000
  after
    :telemetry.detach(__MODULE__)
  end
end

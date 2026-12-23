defmodule PgQueue.PreparedStatementsTest do
  @moduledoc """
  Covers `prepared_statements`: claiming, sending and acknowledging run as
  statements prepared once per connection and reused, and none is prepared
  when the setting is off.
  """
  use PgQueue.QueueCase, async: false

  alias PgQueue.Pgmq
  alias PgQueue.TestRepo

  @queue :prepared

  setup do
    Pgmq.create(@queue)
    :ok
  end

  # The prepared statements `fun` ran. Compares how often each had run before
  # and after, as the pool's connections keep those of earlier tests.
  defp prepared(fun) do
    before = runs()
    fun.()
    for {name, runs} <- runs(), runs > Map.get(before, name, 0), into: MapSet.new(), do: name
  end

  defp runs do
    TestRepo.query!(
      "SELECT name, generic_plans + custom_plans FROM pg_prepared_statements " <>
        "WHERE name LIKE 'pgqueue_%'"
    ).rows
    |> Map.new(fn [name, runs] -> {name, runs} end)
  end

  defp exercise do
    {:ok, _id} = Pgmq.send(@queue, %{"n" => 1})
    {:ok, _ids} = Pgmq.send_batch(@queue, [%{"n" => 2}, %{"n" => 3}, %{"n" => 4}])
    [first, second, third, fourth] = Pgmq.read(@queue, 30, 4)
    true = Pgmq.delete(@queue, first.msg_id)
    true = Pgmq.delete(@queue, second.msg_id, enqueued_at: second.enqueued_at)
    :ok = Pgmq.set_vt(@queue, third.msg_id, 0)
    :ok = Pgmq.snooze(@queue, third.msg_id, 0)
    :ok = Pgmq.snooze(@queue, fourth.msg_id, 0, enqueued_at: fourth.enqueued_at)
    true = Pgmq.archive(@queue, third.msg_id, "completed")
    true = Pgmq.archive(@queue, fourth.msg_id, "completed", %{}, enqueued_at: fourth.enqueued_at)
  end

  test "the hot calls are prepared once per connection and reused" do
    names = prepared(&exercise/0)
    # send, send_batch, read, set_vt, and delete, snooze and archive, each also
    # matched by enqueued_at
    assert MapSet.size(names) == 10

    assert prepared(&exercise/0) == names
  end

  test "nothing is prepared with prepared_statements: false" do
    previous = Application.get_env(:pgqueue, PgQueue, [])
    Application.put_env(:pgqueue, PgQueue, Keyword.put(previous, :prepared_statements, false))
    on_exit(fn -> Application.put_env(:pgqueue, PgQueue, previous) end)

    assert prepared(&exercise/0) == MapSet.new()
  end
end

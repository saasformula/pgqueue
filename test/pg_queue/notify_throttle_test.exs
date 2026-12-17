defmodule PgQueue.NotifyThrottleTest do
  @moduledoc """
  Covers pgqueue's version of pgmq's insert trigger: an insert never waits for
  another transaction holding the queue's throttle row, and the first insert
  once the interval has passed still notifies. Runs on its own connections,
  outside the sandbox, since the case needs two transactions at once.
  """
  use ExUnit.Case, async: false

  @queue "notify_throttle_test"

  setup do
    config = PgQueue.TestRepo.config() |> Keyword.drop([:pool, :pool_size])
    {:ok, first} = Postgrex.start_link(config)
    {:ok, second} = Postgrex.start_link(config)

    Postgrex.query!(first, "SELECT pgmq.create($1)", [@queue])
    Postgrex.query!(first, "SELECT pgmq.enable_notify_insert($1, 0)", [@queue])

    on_exit(fn ->
      {:ok, conn} = Postgrex.start_link(config)
      Postgrex.query!(conn, "SELECT pgmq.drop_queue($1)", [@queue])
    end)

    %{first: first, second: second, config: config}
  end

  defp send_message(conn), do: Postgrex.query!(conn, "SELECT pgmq.send($1, '{}')", [@queue])

  test "an insert doesn't wait for another transaction holding the throttle row", ctx do
    test = self()

    holder =
      Task.async(fn ->
        Postgrex.transaction(ctx.first, fn conn ->
          # Updates the throttle row, and keeps its lock until this commits.
          send_message(conn)
          send(test, :holding)

          receive do
            :commit -> :ok
          end
        end)
      end)

    assert_receive :holding, 5_000

    # pgmq's own trigger waits here for the holder's lock, and the timeout
    # fails the insert.
    assert {:ok, _} =
             Postgrex.transaction(ctx.second, fn conn ->
               Postgrex.query!(conn, "SET LOCAL lock_timeout = '500ms'", [])
               send_message(conn)
             end)

    send(holder.pid, :commit)
    assert {:ok, :ok} = Task.await(holder)
  end

  test "the first insert once the interval has passed notifies", ctx do
    {:ok, listener} = Postgrex.Notifications.start_link(ctx.config)
    channel = PgQueue.Pgmq.notify_channel(@queue)
    {:ok, _ref} = Postgrex.Notifications.listen(listener, channel)

    send_message(ctx.second)

    assert_receive {:notification, _pid, _ref, ^channel, _payload}, 5_000
  end
end

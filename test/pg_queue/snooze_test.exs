defmodule PgQueue.SnoozeTest do
  @moduledoc """
  Covers `PgQueue.Snooze` — pure math, no database. Unlike its Oban counterpart
  there is no backoff correction to test: `PgQueue.Pgmq.snooze/3` rolls back
  `read_ct`, so snoozing never inflates a retry backoff by construction (covered
  in the helpdesk-hosted pgmq suite).
  """
  use ExUnit.Case, async: true

  alias PgQueue.Snooze

  describe "seconds_until/2 and until_ready/2" do
    test "snoozes until a future time, floored by the minimum" do
      future = DateTime.add(DateTime.utc_now(), 3600, :second)

      assert Snooze.seconds_until(future, 5) in 3590..3600
      assert Snooze.until_ready([%{vt: future, read_ct: 0}], 5) in 3590..3600
    end

    test "falls back to the floor for past or unknown times" do
      past = DateTime.add(DateTime.utc_now(), -100, :second)
      future = DateTime.add(DateTime.utc_now(), 3600, :second)

      assert Snooze.seconds_until(nil, 5) == 5
      assert Snooze.seconds_until(past, 5) == 5
      # The earliest blocker governs: a past/imminent one means re-check soon.
      assert Snooze.until_ready([%{vt: past, read_ct: 0}, %{vt: future, read_ct: 0}], 5) == 5
      assert Snooze.until_ready([], 5) == 5
    end

    test "polls a claimed blocker at the floor — it may finish any moment" do
      future = DateTime.add(DateTime.utc_now(), 3600, :second)

      # read_ct > 0 means claimed (executing or backing off): its vt is a
      # worst-case reclaim time, not when it will finish, so don't sleep on it.
      assert Snooze.until_ready([%{vt: future, read_ct: 2}], 5) == 5
    end
  end
end

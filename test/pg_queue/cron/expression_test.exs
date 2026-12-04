defmodule PgQueue.Cron.ExpressionTest do
  use ExUnit.Case, async: true

  alias PgQueue.Cron.Expression

  # 2026-12-07 is a Monday.
  defp at(date, hour, minute), do: NaiveDateTime.new!(date, Time.new!(hour, minute, 0))

  defp runs?(expression, datetime), do: Expression.now?(Expression.parse!(expression), datetime)

  describe "now?/2" do
    test "every minute" do
      assert runs?("* * * * *", at(~D[2026-12-07], 0, 0))
      assert runs?("* * * * *", at(~D[2026-12-31], 23, 59))
    end

    test "values, ranges, steps and lists" do
      expression = "*/15 9-17 * * MON-FRI"

      assert runs?(expression, at(~D[2026-12-07], 9, 0))
      assert runs?(expression, at(~D[2026-12-11], 17, 45))
      refute runs?(expression, at(~D[2026-12-07], 9, 5))
      refute runs?(expression, at(~D[2026-12-07], 18, 0))
      refute runs?(expression, at(~D[2026-12-06], 9, 0))

      assert runs?("0,30 8-18/2 * * *", at(~D[2026-12-07], 10, 30))
      refute runs?("0,30 8-18/2 * * *", at(~D[2026-12-07], 9, 30))
    end

    test "a value with a step runs from it to the field's end" do
      assert runs?("5/20 * * * *", at(~D[2026-12-07], 3, 45))
      refute runs?("5/20 * * * *", at(~D[2026-12-07], 3, 0))
    end

    test "month and weekday names, in any case" do
      assert runs?("0 0 * jan,Dec *", at(~D[2026-12-07], 0, 0))
      refute runs?("0 0 * JAN *", at(~D[2026-12-07], 0, 0))
      assert runs?("0 0 * * mon", at(~D[2026-12-07], 0, 0))
    end

    test "Sunday is 0 and 7" do
      assert runs?("0 0 * * 0", at(~D[2026-12-06], 0, 0))
      assert runs?("0 0 * * 7", at(~D[2026-12-06], 0, 0))
      assert runs?("0 0 * * 5-7", at(~D[2026-12-06], 0, 0))
      refute runs?("0 0 * * 7", at(~D[2026-12-07], 0, 0))
    end

    test "a day of the month or of the week, when both are restricted" do
      expression = "0 0 1 * MON"

      assert runs?(expression, at(~D[2027-01-01], 0, 0))
      assert runs?(expression, at(~D[2026-12-07], 0, 0))
      refute runs?(expression, at(~D[2026-12-08], 0, 0))
    end

    test "both, when either starts with *" do
      assert runs?("0 0 */2 * MON", at(~D[2026-12-07], 0, 0))
      refute runs?("0 0 */2 * MON", at(~D[2026-12-14], 0, 0))
      refute runs?("0 0 */2 * MON", at(~D[2026-12-09], 0, 0))
    end

    test "nicknames" do
      assert runs?("@hourly", at(~D[2026-12-07], 13, 0))
      refute runs?("@hourly", at(~D[2026-12-07], 13, 1))
      assert runs?("@daily", at(~D[2026-12-07], 0, 0))
      assert runs?("@midnight", at(~D[2026-12-07], 0, 0))
      refute runs?("@daily", at(~D[2026-12-07], 1, 0))
      assert runs?("@weekly", at(~D[2026-12-06], 0, 0))
      refute runs?("@weekly", at(~D[2026-12-07], 0, 0))
      assert runs?("@monthly", at(~D[2026-12-01], 0, 0))
      assert runs?("@yearly", at(~D[2027-01-01], 0, 0))
      assert runs?("@annually", at(~D[2027-01-01], 0, 0))
      refute runs?("@yearly", at(~D[2026-12-01], 0, 0))
    end

    test "reads the wall-clock fields of a DateTime" do
      {:ok, datetime, 0} = DateTime.from_iso8601("2026-12-07T09:15:00Z")
      assert Expression.now?(Expression.parse!("15 9 * * MON"), datetime)
    end
  end

  describe "parse/1" do
    test "refuses what is not a cron expression" do
      for {expression, reason} <- [
            {"* * * *", "expected 5 fields"},
            {"* * * * * *", "expected 5 fields"},
            {"60 * * * *", "invalid minute field \"60\""},
            {"* 24 * * *", "invalid hour field \"24\""},
            {"* * 0 * *", "invalid day of the month field \"0\""},
            {"* * * 13 *", "invalid month field \"13\""},
            {"* * * FOO *", "invalid month field \"FOO\""},
            {"* * * * 8", "invalid day of the week field \"8\""},
            {"*/0 * * * *", "invalid minute field \"*/0\""},
            {"5-1 * * * *", "invalid minute field \"5-1\""},
            {"1,,2 * * * *", "invalid minute field \"1,,2\""},
            {"-1 * * * *", "invalid minute field \"-1\""},
            {"1/2/3 * * * *", "invalid minute field \"1/2/3\""},
            {"@reboot", "@reboot is not supported"},
            {"@sometimes", "unknown nickname"}
          ] do
        assert Expression.parse(expression) ==
                 {:error, "invalid cron expression #{inspect(expression)}: #{reason}"}
      end
    end

    test "parse!/1 raises ArgumentError" do
      assert_raise ArgumentError, ~r/expected 5 fields/, fn -> Expression.parse!("* *") end
    end
  end
end

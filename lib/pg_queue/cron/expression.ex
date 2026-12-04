defmodule PgQueue.Cron.Expression do
  @moduledoc """
  A cron expression, parsed: the schedule of a `PgQueue.Cron` entry.

  Five space-separated fields, as in crontab(5):

      ┌───────────── minute (0–59)
      │ ┌─────────── hour (0–23)
      │ │ ┌───────── day of the month (1–31)
      │ │ │ ┌─────── month (1–12, or JAN–DEC)
      │ │ │ │ ┌───── day of the week (0–7, 0 and 7 both Sunday, or SUN–SAT)
      │ │ │ │ │
      * * * * *

  Each field is `*`, a value, a range `a-b`, any of them with a step
  (`*/15`, `8-18/2`, and `5/10` for `5-59/10`), or a comma-separated list of
  these (`0,30`, `MON-FRI,SUN`). Names are case-insensitive and work in
  ranges.

  As in cron itself, and unlike `Oban.Plugins.Cron`, a schedule that restricts
  both the day of the month and the day of the week runs on a day matching
  either: `0 0 1 * MON` runs on the 1st and on every Monday. A field that
  starts with `*` (`*/2` too) restricts nothing for this rule.

  The nicknames `@yearly` (or `@annually`), `@monthly`, `@weekly`, `@daily`
  (or `@midnight`) and `@hourly` stand for their usual expressions. `@reboot`
  is not supported.
  """

  @enforce_keys [:minutes, :hours, :days, :months, :weekdays, :any_day?, :any_weekday?]
  defstruct @enforce_keys

  @type t :: %__MODULE__{
          minutes: MapSet.t(0..59),
          hours: MapSet.t(0..23),
          days: MapSet.t(1..31),
          months: MapSet.t(1..12),
          weekdays: MapSet.t(0..6),
          any_day?: boolean(),
          any_weekday?: boolean()
        }

  @nicknames %{
    "@yearly" => "0 0 1 1 *",
    "@annually" => "0 0 1 1 *",
    "@monthly" => "0 0 1 * *",
    "@weekly" => "0 0 * * 0",
    "@daily" => "0 0 * * *",
    "@midnight" => "0 0 * * *",
    "@hourly" => "0 * * * *"
  }

  @months ~w(JAN FEB MAR APR MAY JUN JUL AUG SEP OCT NOV DEC)
          |> Enum.with_index(1)
          |> Map.new()

  @weekdays ~w(SUN MON TUE WED THU FRI SAT) |> Enum.with_index() |> Map.new()

  # Each field: its name in errors, its bounds and the names it accepts.
  @fields [
    {:minutes, "minute", 0, 59, %{}},
    {:hours, "hour", 0, 23, %{}},
    {:days, "day of the month", 1, 31, %{}},
    {:months, "month", 1, 12, @months},
    {:weekdays, "day of the week", 0, 7, @weekdays}
  ]

  @doc "Parses `expression`. See the moduledoc for the syntax."
  @spec parse(String.t()) :: {:ok, t()} | {:error, String.t()}
  def parse(expression) when is_binary(expression) do
    with {:ok, fields} <- split(expression),
         {:ok, sets} <- parse_fields(fields) do
      [_minute, _hour, day, _month, weekday] = fields

      {:ok,
       struct!(
         __MODULE__,
         sets ++ [any_day?: star?(day), any_weekday?: star?(weekday)]
       )}
    else
      {:error, reason} -> {:error, "invalid cron expression #{inspect(expression)}: #{reason}"}
    end
  end

  @doc "Like `parse/1`, raising `ArgumentError` for an invalid expression."
  @spec parse!(String.t()) :: t()
  def parse!(expression) do
    case parse(expression) do
      {:ok, parsed} -> parsed
      {:error, message} -> raise ArgumentError, message
    end
  end

  @doc """
  Whether the schedule runs in the minute of `datetime`, read as wall-clock
  time: shift it to the schedule's time zone first.
  """
  @spec now?(t(), DateTime.t() | NaiveDateTime.t()) :: boolean()
  def now?(%__MODULE__{} = expression, datetime) do
    MapSet.member?(expression.minutes, datetime.minute) and
      MapSet.member?(expression.hours, datetime.hour) and
      MapSet.member?(expression.months, datetime.month) and
      day?(expression, datetime)
  end

  defp day?(expression, datetime) do
    day? = MapSet.member?(expression.days, datetime.day)
    # Date.day_of_week/1 counts Monday as 1 and Sunday as 7; cron, Sunday as 0.
    weekday? = MapSet.member?(expression.weekdays, rem(Date.day_of_week(datetime), 7))

    if expression.any_day? or expression.any_weekday?,
      do: day? and weekday?,
      else: day? or weekday?
  end

  defp split("@reboot"), do: {:error, "@reboot is not supported"}

  defp split("@" <> _ = nickname) do
    case Map.fetch(@nicknames, String.downcase(nickname)) do
      {:ok, expression} -> split(expression)
      :error -> {:error, "unknown nickname"}
    end
  end

  defp split(expression) do
    case String.split(expression) do
      [_, _, _, _, _] = fields -> {:ok, fields}
      _other -> {:error, "expected 5 fields"}
    end
  end

  defp parse_fields(fields) do
    @fields
    |> Enum.zip(fields)
    |> Enum.reduce_while({:ok, []}, fn {{key, name, min, max, names}, text}, {:ok, acc} ->
      case parse_field(text, min, max, names) do
        {:ok, values} -> {:cont, {:ok, [{key, values} | acc]}}
        :error -> {:halt, {:error, "invalid #{name} field #{inspect(text)}"}}
      end
    end)
    |> case do
      {:ok, sets} -> {:ok, sets |> Enum.reverse() |> Keyword.update!(:weekdays, &sunday/1)}
      error -> error
    end
  end

  # 7 is Sunday too.
  defp sunday(weekdays) do
    if MapSet.member?(weekdays, 7),
      do: weekdays |> MapSet.delete(7) |> MapSet.put(0),
      else: weekdays
  end

  defp parse_field(text, min, max, names) do
    text
    |> String.split(",")
    |> Enum.reduce_while({:ok, MapSet.new()}, fn part, {:ok, acc} ->
      case parse_part(part, min, max, names) do
        {:ok, values} -> {:cont, {:ok, MapSet.union(acc, values)}}
        :error -> {:halt, :error}
      end
    end)
  end

  defp parse_part(part, min, max, names) do
    case String.split(part, "/") do
      [range] ->
        with {:ok, first, last} <- range(range, min, max, names, false),
             do: {:ok, MapSet.new(first..last)}

      [range, step] ->
        with {:ok, step} <- integer(step),
             true <- step > 0,
             {:ok, first, last} <- range(range, min, max, names, true),
             do: {:ok, MapSet.new(first..last//step)},
             else: (_ -> :error)

      _more ->
        :error
    end
  end

  defp range("*", min, max, _names, _step?), do: {:ok, min, max}

  defp range(range, min, max, names, step?) do
    case String.split(range, "-") do
      # With a step, a single value starts a range to the field's end.
      [value] ->
        with {:ok, first} <- value(value, min, max, names),
             do: {:ok, first, if(step?, do: max, else: first)}

      [first, last] ->
        with {:ok, first} <- value(first, min, max, names),
             {:ok, last} <- value(last, min, max, names),
             true <- first <= last,
             do: {:ok, first, last},
             else: (_ -> :error)

      _more ->
        :error
    end
  end

  defp value(text, min, max, names) do
    case Map.fetch(names, String.upcase(text)) do
      {:ok, value} ->
        {:ok, value}

      :error ->
        with {:ok, value} <- integer(text),
             true <- value in min..max,
             do: {:ok, value},
             else: (_ -> :error)
    end
  end

  defp integer(text) do
    if text =~ ~r/\A\d+\z/, do: {:ok, String.to_integer(text)}, else: :error
  end

  defp star?(field), do: String.starts_with?(field, "*")
end

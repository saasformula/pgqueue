defmodule PgQueue.Web.Format do
  @moduledoc false
  # Turning values into the text the pages show.

  @doc "`dt` relative to `now`: `just now`, `12s ago`, `in 3m`, `2h ago`, `4d ago`."
  def relative(nil, _now), do: "—"

  def relative(%DateTime{} = dt, %DateTime{} = now) do
    seconds = DateTime.diff(now, dt, :second)

    cond do
      abs(seconds) < 2 -> "just now"
      seconds > 0 -> span(seconds) <> " ago"
      true -> "in " <> span(-seconds)
    end
  end

  @doc "A number of seconds as its largest unit, `45s`, `3m`, `5h`, `2d`."
  def span(seconds) when seconds < 60, do: "#{seconds}s"
  def span(seconds) when seconds < 3_600, do: "#{div(seconds, 60)}m"
  def span(seconds) when seconds < 86_400, do: "#{div(seconds, 3_600)}h"
  def span(seconds), do: "#{div(seconds, 86_400)}d"

  @doc "A duration with two units, `1m 05s`, `2h 10m`."
  def duration(seconds) when seconds < 60, do: "#{seconds}s"

  def duration(seconds) when seconds < 3_600,
    do: "#{div(seconds, 60)}m #{pad(rem(seconds, 60))}s"

  def duration(seconds) when seconds < 86_400,
    do: "#{div(seconds, 3_600)}h #{pad(div(rem(seconds, 3_600), 60))}m"

  def duration(seconds), do: "#{div(seconds, 86_400)}d #{div(rem(seconds, 86_400), 3_600)}h"

  defp pad(n), do: n |> Integer.to_string() |> String.pad_leading(2, "0")

  @doc "A full UTC timestamp, for titles."
  def timestamp(nil), do: ""

  def timestamp(%DateTime{} = dt),
    do: dt |> DateTime.truncate(:millisecond) |> Calendar.strftime("%Y-%m-%d %H:%M:%S.%f UTC")

  @doc "A count with thousands separators."
  def count(n) when is_integer(n) do
    n
    |> Integer.to_string()
    |> String.reverse()
    |> String.replace(~r/(\d{3})(?=\d)/, "\\1,")
    |> String.reverse()
  end

  def count(_other), do: "0"

  @doc "Compact one-line JSON, cut to `max` characters."
  def preview(term, max \\ 160) do
    json = encode(term, pretty: false)
    if String.length(json) > max, do: String.slice(json, 0, max - 1) <> "…", else: json
  end

  @doc "Indented JSON."
  def pretty(term), do: encode(term, pretty: true)

  defp encode(term, opts) do
    Jason.encode!(term, opts)
  rescue
    _error -> inspect(term, pretty: opts[:pretty])
  end

  @doc "A job state as a title: `Executing`."
  def state(state), do: String.capitalize(state)

  @doc "Milliseconds as the config reads: `1s`, `500ms`, `infinity`."
  def millis(nil), do: "—"
  def millis(:infinity), do: "infinity"
  def millis(ms) when is_integer(ms) and rem(ms, 1_000) == 0, do: span(div(ms, 1_000))
  def millis(ms) when is_integer(ms), do: "#{ms}ms"
end

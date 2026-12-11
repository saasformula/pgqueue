defmodule PgQueue.Web.Crons do
  @moduledoc """
  The configured crontab (`config :pgqueue, PgQueue, crontab:`), for the
  dashboard: each entry with when it was last enqueued and when it runs
  next.

  The last enqueue comes from `cron_enqueuing`, where the scheduler claims
  each minute it enqueues (one row per entry, overwritten every time). Rows
  for names the crontab does not have — entries since removed, or a
  library's own `PgQueue.Cron` scheduler — are listed by `others/1`.
  """

  alias PgQueue.Config
  alias PgQueue.Cron.Expression

  # How far ahead `list/1` looks for an entry's next run.
  @horizon_minutes 60 * 24 * 7

  @type entry :: %{
          name: String.t(),
          schedule: String.t(),
          worker: String.t(),
          args: map(),
          queue: String.t() | nil,
          last_enqueued_at: DateTime.t() | nil,
          next_at: DateTime.t() | nil
        }

  @doc "The configured timezone the crontab is read in."
  @spec timezone() :: String.t()
  def timezone, do: Config.fetch!(:timezone)

  @doc """
  The configured entries, in crontab order. `next_at` is `nil` when the next
  run is more than a week away.
  """
  @spec list(DateTime.t()) :: [entry()]
  def list(now \\ DateTime.utc_now()) do
    fired = fired_at()
    timezone = timezone()

    Enum.map(Config.fetch!(:crontab), fn entry ->
      {schedule, worker, opts} = normalize(entry)
      args = Keyword.get(opts, :args, %{})
      name = key(schedule, worker, args)

      %{
        name: name,
        schedule: schedule,
        worker: inspect(worker),
        args: args,
        queue: opts |> Keyword.get(:queue, worker_queue(worker)) |> then(&(&1 && to_string(&1))),
        last_enqueued_at: Map.get(fired, name),
        next_at: next_at(schedule, timezone, now)
      }
    end)
  end

  @doc "The `cron_enqueuing` rows whose names are not in `entries`, as `{name, fired_at}`."
  @spec others([entry()]) :: [{String.t(), DateTime.t()}]
  def others(entries) do
    names = MapSet.new(entries, & &1.name)
    fired_at() |> Enum.reject(fn {name, _} -> MapSet.member?(names, name) end) |> Enum.sort()
  end

  defp normalize({schedule, worker}), do: {schedule, worker, []}
  defp normalize({schedule, worker, opts}), do: {schedule, worker, opts}

  # The same name `PgQueue.Cron` claims an entry's minutes under.
  defp key(schedule, worker, args) when args == %{}, do: "#{inspect(worker)} #{schedule}"
  defp key(schedule, worker, args), do: "#{inspect(worker)} #{schedule} #{:erlang.phash2(args)}"

  defp worker_queue(worker) do
    if Code.ensure_loaded?(worker) and function_exported?(worker, :new, 2) do
      worker.new(%{}, []).queue
    end
  rescue
    _error -> nil
  end

  defp next_at(schedule, timezone, now) do
    with {:ok, expression} <- Expression.parse(schedule) do
      start = %{DateTime.truncate(now, :second) | second: 0} |> DateTime.add(60)

      Enum.find_value(0..(@horizon_minutes - 1), fn minute ->
        tick = DateTime.add(start, minute * 60)
        if Expression.now?(expression, local(tick, timezone)), do: tick
      end)
    else
      _invalid -> nil
    end
  end

  defp local(tick, "Etc/UTC"), do: tick
  defp local(tick, timezone), do: DateTime.shift_zone!(tick, timezone)

  defp fired_at do
    repo = Config.repo()

    case repo.query("SELECT to_regclass('cron_enqueuing') IS NOT NULL", []) do
      {:ok, %{rows: [[true]]}} ->
        repo.query!("SELECT name, fired_at FROM cron_enqueuing", []).rows
        |> Map.new(fn [name, fired_at] -> {name, fired_at} end)

      _missing ->
        %{}
    end
  end
end

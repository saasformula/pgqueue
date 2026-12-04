defmodule PgQueue.Pruner do
  @moduledoc """
  Periodically deletes archived jobs older than `:max_age` seconds, mirroring
  `Oban.Plugins.Pruner`, and runs each `PgQueue.Extension`'s `prune/1` with the
  same age. Live (in-flight) jobs are untouched — the pruner only trims each
  queue's `pgmq.a_<name>` archive — so terminal history does not grow without
  bound. It trims the configured `:queues` plus every queue that has a
  producer, which covers the ones `PgQueue.Discovery` started at runtime.

  (Oban's `Lifeline` plugin has no explicit counterpart: a job whose runner dies
  mid-flight is rescued automatically once its pgmq visibility timeout elapses.)
  """

  use GenServer

  require Logger

  alias PgQueue.Config
  alias PgQueue.Pgmq

  def start_link(opts) do
    GenServer.start_link(__MODULE__, opts, name: __MODULE__)
  end

  @impl true
  def init(opts) do
    state = %{
      queues: Keyword.get(opts, :queues, []),
      max_age: Keyword.get(opts, :max_age, Config.fetch!(:prune_max_age)),
      interval: Keyword.get(opts, :interval, Config.fetch!(:prune_interval)),
      extensions: Keyword.get(opts, :extensions, []),
      worker_logs_drop_day:
        Keyword.get(opts, :worker_logs_drop_day, Config.fetch!(:worker_logs_drop_day))
    }

    schedule(state.interval)
    {:ok, state}
  end

  @impl true
  def handle_info(:prune, state) do
    pruned =
      (state.queues ++ PgQueue.Producer.running_queues())
      |> Enum.uniq_by(&to_string/1)
      |> Enum.reduce(0, fn queue, acc -> acc + Pgmq.prune_archive(queue, state.max_age) end)

    pruned_by_extensions =
      for extension <- state.extensions,
          PgQueue.Extension.exports?(extension, :prune, 1),
          reduce: 0,
          do: (acc -> acc + prune_extension(extension, state.max_age))

    maintain_worker_logs(state.worker_logs_drop_day)

    if pruned > 0 or pruned_by_extensions > 0 do
      Logger.debug(
        "PgQueue.Pruner: pruned #{pruned} archived jobs, #{pruned_by_extensions} extension rows"
      )
    end

    schedule(state.interval)
    {:noreply, state}
  end

  def handle_info(_msg, state), do: {:noreply, state}

  # One extension's failure must not stop the archive trimming or the others.
  defp prune_extension(extension, max_age) do
    case extension.prune(max_age) do
      count when is_integer(count) -> count
      _other -> 0
    end
  rescue
    error ->
      Logger.warning("PgQueue.Pruner: #{inspect(extension)} prune failed: #{inspect(error)}")
      0
  end

  # Keeps `worker_logs`' monthly partitions when it is on: creates this and
  # next month's, drops past months' from the drop day on. A missing table
  # only logs.
  defp maintain_worker_logs(drop_day) do
    if PgQueue.WorkerLog.enabled?(),
      do: PgQueue.WorkerLog.maintain(Date.utc_today(), drop_day)
  rescue
    error -> Logger.warning("PgQueue.Pruner: worker_logs maintenance failed: #{inspect(error)}")
  end

  defp schedule(interval), do: Process.send_after(self(), :prune, interval)
end

defmodule PgQueue.WorkerLog.Maintenance do
  @moduledoc """
  Keeps `worker_logs`' monthly partitions: drops every partition of a month
  before the current one and makes sure this year's and next year's exist.

  `PgQueue.child_specs/0` schedules it at 03:00 UTC on the 14th of each month
  (`crontab/1`) on its own `PgQueue.Cron` instance whenever `db_worker_logs`
  is on, on the `worker_logs_queue` queue (default `:default`), which some
  node must run. A month's rows therefore live until the 14th of the next.
  """
  use PgQueue.Worker, queue: :default, max_attempts: 3

  alias PgQueue.Config
  alias PgQueue.WorkerLog

  @schedule "0 3 14 * *"

  @doc "The crontab entry, or `[]` when `db_worker_logs` is off."
  @spec crontab(keyword()) :: [PgQueue.Cron.entry()]
  def crontab(config \\ Config.all()) do
    if config[:db_worker_logs] == false,
      do: [],
      else: [{@schedule, __MODULE__, queue: config[:worker_logs_queue]}]
  end

  @impl true
  def perform(_job) do
    run(Date.utc_today())
    :ok
  end

  @doc "Drops the months before `today`'s and creates this and next year's."
  @spec run(Date.t(), module()) :: [String.t()]
  def run(%Date{year: year} = today, repo \\ Config.repo()) do
    WorkerLog.create_monthly_partitions(repo, year)
    WorkerLog.create_monthly_partitions(repo, year + 1)
    WorkerLog.drop_partitions_before(repo, today)
  end
end

# Validates PgQueue.Cron against a REAL Postgres connection running pgmq — no
# Ecto SQL sandbox, real clocks.
#
# Starts three schedulers with the same crontab, as three nodes would, and
# waits for the next whole minute. Checks what the sandboxed suite cannot:
#
#   * the scheduler's timer fires at the start of the minute
#   * the minute is enqueued once, with the three racing in real transactions
#   * an entry not due that minute enqueues nothing
#   * the job enqueued runs and completes
#
# Run from the repo root, against the suite's `pgqueue_test` database unless
# DATABASE_URL names another:
#
#     mix run --no-start scripts/real_cron_e2e.exs
#
# It creates a throwaway queue, drops it (and its rows in pgmq.pgqueue_cron),
# and exits non-zero if any check fails. Takes up to ~65s.

{:ok, _} = Application.ensure_all_started(:ecto_sql)
Logger.configure(level: :warning)

url = System.get_env("DATABASE_URL") || "ecto://postgres:postgres@localhost/pgqueue_test"

defmodule PgQueueCronValidation.Repo do
  use Ecto.Repo, otp_app: :pgqueue, adapter: Ecto.Adapters.Postgres
end

defmodule PgQueueCronValidation.Worker do
  @moduledoc false
  use PgQueue.Worker, queue: :pgqueue_cron_validation

  @impl true
  def perform(_job), do: :ok
end

alias PgQueueCronValidation.{Repo, Worker}

queue = :pgqueue_cron_validation
Application.put_env(:pgqueue, PgQueueCronValidation.Repo, url: url, pool_size: 5)
Application.put_env(:pgqueue, PgQueue, repo: Repo)
{:ok, _} = Repo.start_link()
PgQueue.Migration.install_pgmq(Repo)

PgQueue.Pgmq.drop(queue)
PgQueue.Pgmq.create(queue)

cleanup = fn ->
  PgQueue.Pgmq.drop(queue)

  if Repo.query!("SELECT to_regclass('pgmq.pgqueue_cron') IS NOT NULL").rows == [[true]],
    do: Repo.query!("DELETE FROM pgmq.pgqueue_cron WHERE name LIKE $1", ["#{inspect(Worker)} %"])
end

cleanup.()
PgQueue.Pgmq.create(queue)

crontab = [{"* * * * *", Worker}, {"0 0 1 1 *", Worker}]

for name <- [:cron_a, :cron_b, :cron_c] do
  {:ok, _} = PgQueue.Cron.start_link(name: name, crontab: crontab)
end

now = DateTime.utc_now()
next = DateTime.add(%{now | second: 0, microsecond: {0, 0}}, 60)
IO.puts("Three schedulers started; waiting for #{next} (#{DateTime.diff(next, now)}s)")
Process.sleep(DateTime.diff(next, now, :millisecond) + 3_000)

checks = [
  {"the minute was enqueued once by three schedulers",
   fn ->
     case PgQueue.Pgmq.list(queue) do
       [%{message: %{"meta" => %{"cron_expr" => "* * * * *"}}}] -> true
       other -> {false, other}
     end
   end},
  {"the minute was recorded as the entry's last run",
   fn ->
     case Repo.query!("SELECT fired_at FROM pgmq.pgqueue_cron WHERE name = $1", [
            "#{inspect(Worker)} * * * * *"
          ]).rows do
       [[fired_at]] -> DateTime.compare(fired_at, next) == :eq || {false, fired_at}
       other -> {false, other}
     end
   end},
  {"the job runs and completes",
   fn ->
     PgQueue.drain_queue(queue) == %{
       completed: 1,
       cancelled: 0,
       discarded: 0,
       retried: 0,
       snoozed: 0
     }
   end}
]

failures =
  for {label, check} <- checks, reduce: 0 do
    acc ->
      case check.() do
        true ->
          IO.puts("  ok    #{label}")
          acc

        other ->
          IO.puts("  FAIL  #{label}: #{inspect(other)}")
          acc + 1
      end
  end

cleanup.()

if failures > 0, do: System.halt(1), else: IO.puts("All cron checks passed")

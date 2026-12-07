# Validates PgQueue.Cron against a REAL Postgres connection running pgmq — no
# Ecto SQL sandbox, real clocks.
#
# Starts three schedulers with the same crontab, as three nodes would, and
# waits for the next whole minute. Checks what the sandboxed suite cannot:
#
#   * the scheduler's timer fires at the start of the minute
#   * the minute is enqueued once, as the entry's own job, with the three
#     racing for it in real transactions
#   * an entry not due that minute enqueues nothing
#   * the job enqueued runs and completes, and cron_logs names its message
#
# Run from the repo root, against the suite's `pgqueue_test` database unless
# DATABASE_URL names another:
#
#     mix run --no-start scripts/real_cron_e2e.exs
#
# It creates a throwaway queue, drops it (and its rows in cron_logs and
# worker_logs), and exits non-zero if any check fails. Takes up to ~65s.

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
  def perform(_job) do
    :counters.add(:persistent_term.get(__MODULE__), 1, 1)
    :ok
  end
end

alias PgQueueCronValidation.{Repo, Worker}

:persistent_term.put(Worker, :counters.new(1, []))
ran_once? = fn -> :counters.get(:persistent_term.get(Worker), 1) == 1 end

queue = :pgqueue_cron_validation
Application.put_env(:pgqueue, PgQueueCronValidation.Repo, url: url, pool_size: 5)
Application.put_env(:pgqueue, PgQueue, repo: Repo)
{:ok, _} = Repo.start_link()
PgQueue.Migration.install_pgmq(Repo)

PgQueue.Pgmq.drop(queue)
PgQueue.Pgmq.create(queue)

cleanup = fn ->
  PgQueue.Pgmq.drop(queue)

  Repo.query!("DELETE FROM cron_logs WHERE name LIKE $1", ["#{inspect(Worker)} %"])

  # Only a failed run writes worker_logs rows, which the suite reads whole.
  # They go by queue (`query`, not `query!`: a database the suite never ran
  # on has no such table).
  Repo.query("DELETE FROM worker_logs WHERE queue = $1", [to_string(queue)])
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

enqueued = PgQueue.Pgmq.list(queue)
worker = to_string(Worker)

checks = [
  {"one of the three schedulers enqueued the minute, as the entry's own job",
   fn ->
     case enqueued do
       [%{message: %{"worker" => ^worker, "meta" => %{"cron_expr" => "* * * * *"}}}] -> true
       other -> {false, other}
     end
   end},
  {"the job runs, and the entry ran once",
   fn ->
     PgQueue.drain_queue(queue) == %{
       completed: 1,
       cancelled: 0,
       discarded: 0,
       retried: 0,
       snoozed: 0
     } and
       ran_once?.()
   end},
  {"the minute was recorded with the message enqueued for it",
   fn ->
     claimant = with [%{msg_id: id}] <- enqueued, do: "#{queue}:#{id}"

     case Repo.query!("SELECT fired_at, claimed_by FROM cron_logs WHERE name = $1", [
            "#{inspect(Worker)} * * * * *"
          ]).rows do
       [[fired_at, ^claimant]] -> DateTime.compare(fired_at, next) == :eq || {false, fired_at}
       other -> {false, other}
     end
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

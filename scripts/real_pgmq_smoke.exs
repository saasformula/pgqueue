# Validates the low-level PgQueue.Pgmq client and the PgQueue engine against a
# REAL Postgres connection running pgmq — no Ecto SQL sandbox, so every operation
# runs in its own committed transaction and `clock_timestamp()` advances normally.
#
# Runs on STOCK Postgres: the script installs pgmq from the vendored pure-SQL file
# (`PgQueue.Migration.install_pgmq/1`), so no `CREATE EXTENSION` / extension files
# are required. Run from the repo root, against the suite's `pgqueue_test`
# database unless DATABASE_URL names another:
#
#     mix run --no-start scripts/real_pgmq_smoke.exs
#     DATABASE_URL=ecto://user:pass@host/db mix run --no-start scripts/real_pgmq_smoke.exs
#
# It creates a handful of throwaway pgmq queues, runs, drops them (and their
# rows in worker_logs), and exits non-zero if any check fails. Runs in ~1s.

{:ok, _} = Application.ensure_all_started(:ecto_sql)

url = System.get_env("DATABASE_URL") || "ecto://postgres:postgres@localhost/pgqueue_test"

defmodule PgQueueSmoke.Repo do
  use Ecto.Repo, otp_app: :pgqueue, adapter: Ecto.Adapters.Postgres
end

defmodule PgQueueSmoke.Worker do
  @moduledoc false
  use PgQueue.Worker, queue: :smoke, max_attempts: 3

  @impl true
  def perform(%PgQueue.Job{args: args}) do
    case args["outcome"] do
      "cancel" -> {:cancel, :requested}
      "error" -> {:error, :boom}
      "discard" -> {:discard, :unsupported}
      _ -> :ok
    end
  end
end

alias PgQueue.Pgmq
alias PgQueueSmoke.Repo
alias PgQueueSmoke.Worker

# Every queue this script touches, so it can drop them all on the way out.
queues = [
  :smoke_pgmq,
  :smoke_delay,
  :smoke_ops,
  :smoke_batch,
  :smoke_ok,
  :smoke_cancel,
  :smoke_discard,
  :smoke_retry
]

# Configure the repo through the application env (not start_link opts) so
# `Repo.config/0` reflects it — the pattern a real host uses (and the one
# PgQueue.Notifier requires, should notify checks ever land here).
Application.put_env(:pgqueue, PgQueueSmoke.Repo, url: url, pool_size: 4, log: false)
{:ok, _} = Repo.start_link()
Application.put_env(:pgqueue, PgQueue, repo: Repo)

PgQueue.Migration.install_pgmq(Repo)

# Drops every queue, and the rows the failing jobs commit to worker_logs, since
# the suite reads that table whole (`query`, not `query!`: a database the suite
# never ran on has no such table).
cleanup = fn ->
  for q <- queues, do: Repo.query("SELECT pgmq.drop_queue($1)", [to_string(q)])
  Repo.query("DELETE FROM worker_logs WHERE queue = ANY($1)", [Enum.map(queues, &to_string/1)])
end

# Start from a clean slate in case a previous run was interrupted, then
# provision every queue up front, as `PgQueue.Initializer` does at boot in a
# host app — the enqueue path does not create queues on demand.
cleanup.()
for q <- queues, do: :ok = Pgmq.create(q)

{:ok, _} = Agent.start_link(fn -> {0, 0} end, name: PgQueueSmoke.Results)

check = fn label, ok? ->
  Agent.update(PgQueueSmoke.Results, fn {p, f} -> if ok?, do: {p + 1, f}, else: {p, f + 1} end)
  IO.puts(if(ok?, do: "  \e[32m✓\e[0m ", else: "  \e[31m✗ FAIL:\e[0m ") <> label)
end

IO.puts("\n== PgQueue.Pgmq + engine validation (real connection) ==\n")

try do
  # ── pgmq client primitives ──
  IO.puts("-- client primitives --")
  q = :smoke_pgmq

  {:ok, id1} = Pgmq.send(q, %{"n" => 1})
  {:ok, _id2} = Pgmq.send(q, %{"n" => 2})

  check.(
    "send/3 returns msg_ids; list shows read_ct 0",
    match?([%{read_ct: 0}, %{read_ct: 0}], Pgmq.list(q))
  )

  claimed = Pgmq.read(q, 30, 10)

  check.(
    "read/3 claims the 2 visible msgs and bumps read_ct to 1",
    length(claimed) == 2 and Enum.all?(claimed, &(&1.read_ct == 1))
  )

  check.(
    "re-read immediately returns nothing (visibility timeout in effect)",
    Pgmq.read(q, 30, 10) == []
  )

  true = Pgmq.delete(q, id1)

  check.(
    "delete/2 removes a message without archiving",
    Enum.all?(Pgmq.list(q), &(&1.msg_id != id1)) and Pgmq.archived(q) == []
  )

  qd = :smoke_delay
  {:ok, _} = Pgmq.send(qd, %{"n" => 3}, delay: 100)

  check.(
    "delayed send is queued but not visible to read/3",
    Pgmq.read(qd, 30, 10) == [] and length(Pgmq.list(qd)) == 1
  )

  # A fresh queue for the archive/set_vt/snooze checks.
  q2 = :smoke_ops
  {:ok, mid} = Pgmq.send(q2, %{"k" => "v"})
  true = Pgmq.archive(q2, mid, "cancelled", %{reason: "nope"})

  check.(
    "archive/4 archives via pgmq.archive with a stamped status + metadata",
    Pgmq.list(q2) == [] and
      match?([%{status: "cancelled", metadata: %{"reason" => "nope"}}], Pgmq.archived(q2))
  )

  check.(
    "archive/4 is first-stamp-wins: a second archive is a no-op",
    Pgmq.archive(q2, mid, "completed") == false and
      match?([%{status: "cancelled"}], Pgmq.archived(q2))
  )

  # Another transaction archives the message, without a status, while this call
  # waits for it: the archived row is newer than this call's first statement.
  {:ok, raced} = Pgmq.send(q2, %{"k" => "raced"})
  script = self()

  other =
    Task.async(fn ->
      Repo.transaction(fn ->
        Repo.query!("SELECT pgmq.archive($1, $2::bigint)", [to_string(q2), raced])
        send(script, :archived_elsewhere)
        Process.sleep(200)
      end)
    end)

  receive do: (:archived_elsewhere -> :ok)
  moved? = Pgmq.archive(q2, raced, "completed")
  Task.await(other)

  check.(
    "archive/4 stamps a message another transaction archived while it waited",
    moved? == false and
      match?(%{status: "completed"}, Enum.find(Pgmq.archived(q2), &(&1.msg_id == raced)))
  )

  {:ok, mid2} = Pgmq.send(q2, %{"k" => "vt"})
  [_] = Pgmq.read(q2, 30, 1)
  check.("message invisible after claim", Pgmq.read(q2, 30, 1) == [])
  :ok = Pgmq.set_vt(q2, mid2, 0)

  check.(
    "set_vt/3 to 0 makes it visible again (read_ct now 2)",
    match?([%{msg_id: ^mid2, read_ct: 2}], Pgmq.read(q2, 30, 1))
  )

  :ok = Pgmq.snooze(q2, mid2, 0)

  check.(
    "snooze/3 reschedules and rolls back read_ct",
    match?([%{msg_id: ^mid2, read_ct: 2}], Pgmq.read(q2, 30, 1))
  )

  q3 = :smoke_batch
  {:ok, ids} = Pgmq.send_batch(q3, [%{"b" => 1}, %{"b" => 2}, %{"b" => 3}])
  check.("send_batch/3 inserts many, returns ids", length(ids) == 3)
  m = Pgmq.metrics(q3)
  check.("metrics/1 reports queue length", m.queue_length == 3)
  check.("purge/1 empties the queue", Pgmq.purge(q3) == 3 and Pgmq.list(q3) == [])

  # ── engine outcomes via drain_queue/2 ──
  IO.puts("-- engine drain outcomes --")

  eq = :smoke_ok
  {:ok, _} = PgQueue.insert(Worker.new(%{"outcome" => "ok"}, queue: eq))

  check.(
    "drain: :ok -> completed",
    match?(%{completed: 1}, PgQueue.drain_queue(eq)) and
      match?([%{status: "completed"}], Pgmq.archived(eq))
  )

  cq = :smoke_cancel
  {:ok, _} = PgQueue.insert(Worker.new(%{"outcome" => "cancel"}, queue: cq))
  PgQueue.drain_queue(cq)

  check.(
    "drain: {:cancel, _} -> cancelled",
    match?([%{status: "cancelled", metadata: %{"reason" => ":requested"}}], Pgmq.archived(cq))
  )

  dq = :smoke_discard
  {:ok, _} = PgQueue.insert(Worker.new(%{"outcome" => "error"}, queue: dq, max_attempts: 1))

  check.(
    "drain: error at max_attempts 1 -> discarded",
    match?(%{discarded: 1}, PgQueue.drain_queue(dq)) and
      match?([%{status: "discarded"}], Pgmq.archived(dq))
  )

  rq = :smoke_retry
  {:ok, _} = PgQueue.insert(Worker.new(%{"outcome" => "error"}, queue: rq, max_attempts: 2))

  check.(
    "drain: error below max_attempts -> retried, left queued with read_ct 1",
    match?(%{retried: 1}, PgQueue.drain_queue(rq)) and match?([%{read_ct: 1}], Pgmq.list(rq)) and
      Pgmq.archived(rq) == []
  )
rescue
  e ->
    IO.puts("  \e[31m✗ EXCEPTION:\e[0m " <> Exception.format(:error, e, __STACKTRACE__))
    Agent.update(PgQueueSmoke.Results, fn {p, f} -> {p, f + 1} end)
after
  cleanup.()
end

{pass, fail} = Agent.get(PgQueueSmoke.Results, & &1)
IO.puts("\n#{pass} passed, #{fail} failed\n")
System.halt(if fail == 0, do: 0, else: 1)

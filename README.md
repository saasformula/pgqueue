# PgQueue

A reusable, dependency-light background-job library backed by
[pgmq](https://github.com/pgmq/pgmq) — Oban-style ergonomics, self-contained
implementation.

Reach for it when an app needs durable background jobs with the benefits of
pgmq which are:

- **No extra infrastructure** — queues are tables and SQL functions in the
  Postgres you already run, so there is no broker to operate and jobs commit
  or roll back with the rest of your transaction.
- **Crash-safe delivery** — claiming a job hides it for a visibility timeout
  instead of removing it, so no other node takes it meanwhile and, if its node
  dies, it becomes claimable again on its own.
- **A queryable history** — finished jobs can move to an archive table, where
  plain SQL can inspect them.

The host supplies its own Ecto repo and adds `PgQueue.child_specs/0` to its
supervision tree. `PgQueue` depends only on `:ecto_sql`, `:postgrex`, and
`:jason`, and runs on **stock PostgreSQL** — pgmq is vendored as a pure-SQL
install (100% pl/pgSQL, no `CREATE EXTENSION`).

## Features

- At-least-once delivery with per-queue concurrency limits.
- `Ecto.Multi` steps (`insert/3,4`, `insert_all/3,4`) that enqueue jobs with
  the rest of a transaction.
- Retries with exponential backoff (Oban-style `max_attempts`, a per-worker
  `backoff:` shape or `backoff/1`), per-attempt `timeout:`, plus
  `{:cancel, _}` and attempt-neutral `{:snooze, _}`.
- Finished jobs are archived as their record by default. A completed job can
  instead be deleted outright, per worker or per job (`ack: :delete`), when
  the record lives elsewhere, or left to a worker that removes its own message
  (`ack: :ignore`); cancelled and discarded jobs are always archived.
- Poison-message safety: a job whose worker module no longer exists fails
  through the normal retry/discard path (a newer node can still claim it
  mid-rolling-deploy), and an undecodable message is archived `discarded` at
  claim time — neither can crash a producer.
- **Unique jobs** — Oban's `unique:` option (fields, keys, period, states),
  enforced by a partial unique index on each queue: no advisory lock, one
  `INSERT ... ON CONFLICT` statement when only queued jobs count, and
  nothing extra for jobs without it.
- **Chains** — strict per-partition FIFO ordering via `PgQueue.Chain`.
- **Scheduled jobs** — a `crontab:` of cron expressions, like Oban's Cron
  plugin, enqueued once per minute however many nodes run it.
- **Pausing queues** — `PgQueue.pause_queue/1` / `resume_queue/1` stop and
  restart claiming on every node, and the pause outlasts restarts and deploys.
  `pause_all_queues/0` / `resume_all_queues/0` do it for every queue.
- **Starting and stopping queues** — `PgQueue.start_queue/2` /
  `stop_queue/2` change which queues the nodes run, without a deploy.
- Opt-in **LISTEN/NOTIFY** wakes so jobs start in milliseconds instead of on
  the next poll tick; polling remains the self-healing fallback.
- **Built for bursts** — the producer spends few database reads on a burst of
  jobs:
  - When many jobs finish at once, it replaces them all with one read.
  - When jobs are enqueued while that read is still waiting to run, the
    notification adds no read of its own: the waiting read picks up the new
    jobs too.

  Every read spared is a round trip to Postgres that the next jobs don't
  wait behind. In a burst of 10,000 jobs, a worker is idle for only 2 to 5 ms
  between one job and the next, so workers are busy 90% of the time with jobs
  of 10 ms and 97% with jobs of 100 ms. A burst of jobs that do nothing clears
  in about 1.2 seconds, or 8,100 jobs a second (concurrency of 100, with
  Postgres and the app on 2 CPUs each).
- **Extensions** — libraries built on the queue plug in through
  `PgQueue.Extension`: supervised children, notifier channels and pruning,
  plus the worker hook `on_discard/2`.
- Inline / manual **test modes** with `assert_enqueued` helpers.

## Adopting PgQueue in a host app

1. Add the dependency:

   ```elixir
   {:pgqueue, "~> 0.3"}
   ```

2. Configure it against the host's repo — **via app env, not repo
   `start_link` opts** (`PgQueue.Notifier` derives its LISTEN connection from
   `repo.config/0`, which start-link opts don't reach):

   ```elixir
   config :pgqueue, PgQueue,
     repo: MyApp.Repo,
     queues: [default: 10, mailers: 5, webhooks: [concurrency: 5, fifo: true]],
     notify: true,
     poll_interval: :timer.seconds(1),
     job_timeout: 300,
     prune_max_age: 60 * 60 * 24 * 7,
     prune_interval: :timer.hours(1)
   ```

   A queue is `name: concurrency`, or `name: [concurrency: n, fifo: true]`
   for strict-FIFO claiming — dedicate `fifo` queues to `PgQueue.Chain`
   workloads. Any entry may also set `poll_interval` and `job_timeout` (how
   long a claimed job stays hidden from other claimers: ms, or `:infinity`,
   the default 3-day claim), each overriding the global one for that queue:
   `layouts: [concurrency: 2, job_timeout: :timer.minutes(5)]` claims a dead
   runner's job again within 5 minutes. Other keys: `notify_throttle_ms`
   (default 250), `queue_scan_interval`
   (see below), `crontab` and `timezone` (see "Scheduled jobs"), `extensions`
   (see below), `testing` (`:inline` / `:manual`),
   `db_worker_logs` (default `true`, see "Telemetry and worker_logs"),
   `worker_logs_queue` (default `:default`) and `prepared_statements`
   (default `true`: claiming, sending and acknowledging run as named prepared
   statements, one round trip each; set `false` behind a pooler in
   transaction mode).

   A queue's name is a lowercase letter, then lowercase letters, digits and
   `_`, 47 characters at most. pgmq accepts others (`"My_Queue"`,
   `"my-queue"`), but pgqueue could not acknowledge their jobs, so an entry
   with such a name or `:prefix` raises at boot, and so does building or
   inserting a job for such a queue.

   **Queues created at runtime.** An entry with a `:prefix` option covers
   every queue whose name starts with that string, including queues created
   after boot (one per workflow, tenant or integration). Its key only names
   the group:

   ```elixir
   queues: [
     default: 10,
     workflows: [prefix: "wf_", concurrency: 5, poll_interval: 30_000],
     wf_3f9a2c1b: 2
   ]
   ```

   An exact entry wins over a prefix entry, and the longest prefix wins.
   `PgQueue.Discovery` starts reading a matching queue within
   `queue_scan_interval` (default 30 s) of its creation, or at once on every
   instance with `notify: true` when it was created through
   `PgQueue.Pgmq.create/1`, and stops when the queue is dropped. pgqueue
   creates no queue for a prefix entry, and a queue that matches no entry is
   not read. Every matching queue is polled on every instance, so a long
   `poll_interval` with `notify: true` keeps many idle queues cheap.

   Whoever owns such a queue may drop it at any time, and may create it
   again under the same name: pgqueue never creates one itself
   (`PgQueue.Pgmq.exists?/1` tells whether it is there), and a job still
   running from a dropped queue cannot acknowledge a message of its
   replacement.

3. Add `PgQueue.child_specs/0` to the supervision tree **after the repo**:

   ```elixir
   children = [MyApp.Repo] ++ PgQueue.child_specs()
   ```

4. Install pgmq and provision queues in a migration:

   ```elixir
   defmodule MyApp.Repo.Migrations.InstallPgQueue do
     use Ecto.Migration
     def up,   do: PgQueue.Migration.up(queues: [:default, :mailers, :webhooks])
     def down, do: PgQueue.Migration.down(queues: [:default, :mailers, :webhooks])
   end
   ```

   Listing queues in the migration is optional — any configured queue is
   otherwise created at boot by `PgQueue.Initializer`. For prod installs
   outside a migration, `PgQueue.Migration.install_pgmq/1` also runs from a
   release `eval`, IEx, or `mix pgqueue.install`.

   Create the `worker_logs` table too (unless you set `db_worker_logs: false`):

   ```elixir
   defmodule MyApp.Repo.Migrations.AddPgQueueWorkerLogs do
     use Ecto.Migration
     def up,   do: PgQueue.Migration.up_worker_logs()
     def down, do: PgQueue.Migration.down_worker_logs()
   end
   ```

## Telemetry and worker_logs

Every run of `perform/1` emits, in the job's own process (`:telemetry.span/3`
semantics, mirroring Oban's `[:oban, :job, ...]`):

| Event | Measurements | Metadata |
| --- | --- | --- |
| `[:pgqueue, :job, :start]` | `system_time`, `monotonic_time` | `job` (`%PgQueue.Job{}`), `worker`, `queue`, `attempt` |
| `[:pgqueue, :job, :stop]` | `duration`, `monotonic_time` | the above + `result_kind` (`:ok` / `:error` / `:cancel` / `:snooze`), `result` (raw return), `state` (`:success` / `:failure` / `:cancelled` / `:snoozed`) |
| `[:pgqueue, :job, :exception]` | `duration`, `monotonic_time` | the above + `kind`, `reason`, `stacktrace`, `result_kind: :exception` |

A raise, exit or throw emits `:exception` instead of `:stop`. A job killed by its
`timeout/1` emits `:start` only.

`worker_logs` gets one row whenever `perform/1` returns anything but `:ok` /
`{:ok, _}` or raises: `msg_id`, `worker`, `queue`, `attempt`, `result_kind`,
`error_kind` (an exception's module, or the atom / leading tuple atom of the
reason — never a message), `tenant_code` (from the args, when present) and
`inserted_at`. Error messages and args are never stored. The row is written
after `perform/1` returns, through the configured repo, so a transaction the
job rolled back cannot erase it. The table is partitioned by month on
`inserted_at` (UTC, `worker_logs_YYYY_MM`). `up_worker_logs/1` creates this
year's and next year's partitions (`years:` to choose);
`PgQueue.WorkerLog.create_monthly_partitions/3` adds a year's later, and
`PgQueue.WorkerLog.drop_partitions_before/2` drops past months.
While `db_worker_logs` is on, `PgQueue.WorkerLog.Maintenance` runs at 03:00
UTC on the 14th of each month (its own `PgQueue.Cron` instance, on the
`worker_logs_queue` queue, default `:default` — some node must run it): it
drops every earlier month and creates this and next year's partitions.
Turn the table off with `db_worker_logs: false`; telemetry stays on.

## Defining and enqueuing a worker

```elixir
defmodule MyApp.WelcomeEmail do
  use PgQueue.Worker, queue: :mailers, max_attempts: 5

  @impl true
  def perform(%PgQueue.Job{args: %{"user_id" => id}}) do
    # :ok | {:cancel, reason} | {:error, reason} | {:snooze, seconds}
    MyApp.Mailer.welcome(id)
  end
end

# enqueue
%{user_id: user.id} |> MyApp.WelcomeEmail.new() |> PgQueue.insert()

# enqueue many at once: returns the jobs, in order, with their ids
users |> Enum.map(&MyApp.WelcomeEmail.new(%{user_id: &1.id})) |> PgQueue.insert_all()
```

`insert/1` and `insert_all/1` honor the configured test mode (inline / manual /
real enqueue). `insert_all/2` sends consecutive jobs that share a queue and a
delay as one `pgmq.send_batch`, every batch in one transaction, and numbers
each queue's jobs in the order given (so a chain partition runs them in that
order). A unique job goes alone through the unique insert (see "Unique jobs").

## Retries, timeouts, acknowledgement and chains

- **Backoff and timeouts** — `use PgQueue.Worker, backoff: [initial: 1,
  factor: 2, max: 60, jitter: false]` shapes the retry delay (or define
  `backoff/1`); `timeout: ms` (or `timeout/1`) kills an attempt that runs too
  long, failing it with `{:error, {:timeout, ms}}`. Keep timeouts below the
  queue's `job_timeout`.
- **Archive or delete** — a finished job (completed, cancelled or discarded)
  is archived with its outcome by default and kept for `prune_max_age`.
  `use PgQueue.Worker, ack: :delete`, or `MyWorker.new(args, ack: :delete)`
  per job, deletes its message instead — for jobs whose record lives elsewhere
  or whose payload should not be kept. `ack: :ignore` leaves the message to a
  worker that removes it itself, in the transaction that records its work, so
  pgqueue spends no statement on it. Either applies only when the job
  completes: a cancelled or discarded job is always archived with its
  outcome. See "Acknowledgement" in
  `PgQueue.Worker`.
- **`PgQueue.Chain`** — strict per-partition FIFO
  (`chain: [by: [args: :key]]`, with `:hold` policies). Jobs are stamped with
  pgmq's `x-pgmq-group` header per partition; on a `fifo: true` queue the
  producer claims one in-flight message per group.

## Unique jobs

`unique:` keeps a job from being enqueued while another with the same key
counts, as Oban's option does:

```elixir
use PgQueue.Worker, queue: :sync, unique: [period: :infinity, states: :incomplete]

# or per job, replacing the worker's (`unique: false` turns it off):
MyApp.SyncJob.new(%{account_id: 42}, unique: [keys: [:account_id], period: 300])
```

`PgQueue.insert/2` then returns `{:ok, job}` with `conflict?: true` and the
`id` of the job holding the key, and `PgQueue.insert_all/2` checks each unique
job the same way, one at a time between the batches of the others. The options are Oban's: `fields` (`:worker`,
`:args`, and `:metadata` for Oban's `:meta`), `keys`, `period` (seconds, `{n, :hour}` or `:infinity`),
`states` (`:incomplete`, `:successful` — the default — or `:all`) and
`timestamp: :inserted_at`. Two things differ:

- A job still on the queue — waiting, scheduled, running, retrying or
  snoozed — always counts, however old; `period` only bounds finished jobs,
  which count while the archive keeps them (`prune_max_age`).
- `states` that count completed jobs need archived ones: they refuse
  `ack: :delete` and `ack: :ignore`, which leave a completed job no archive
  row. `states: :incomplete`, or a list adding only `:cancelled` and
  `:discarded` to the queued states, works with any `ack`.

The key, a UUIDv8 hashed from the covered fields, rides in the message's
`x-pgqueue-unique` header. A partial unique index on the queue table holds
one queued job per key and a partial index on the archive finds the finished
ones, so a unique insert is a single statement when only queued jobs count,
and adds one re-check otherwise. Jobs without `unique:` are untouched.
`PgQueue.Pgmq.create/1` builds the indexes, at boot for configured queues;
on a large archive, build them first with
`PgQueue.Migration.up_unique_indexes(queues: [...], concurrently: true)`.
See `PgQueue.Unique` for the details.

## Pausing queues

```elixir
:ok = PgQueue.pause_queue(:webhooks)
PgQueue.queue_paused?(:webhooks)  #=> true
PgQueue.paused_queues()           #=> ["webhooks"]
:ok = PgQueue.resume_queue(:webhooks)
```

A paused queue is claimed by no node: the jobs already running finish, and
new jobs are still enqueued, waiting for the resume. The pause is a row in
pgqueue's `paused_queues` table, read in the statement each producer claims
with, so it needs no message to reach the other nodes and it lasts across
restarts and deploys until `resume_queue/1`. A resume starts the queue at
once on this node, and on every node with `notify: true` (otherwise at their
next poll). `pause_queue/1` returns `{:error, :unknown_queue}` for a queue
pgmq does not have. `PgQueue.drain_queue/2` ignores pauses.

`PgQueue.pause_all_queues/0` pauses every queue in the database at once, those
created at runtime included, and `PgQueue.resume_all_queues/0` resumes every
paused queue. A queue created after `pause_all_queues/0` is not paused.

`PgQueue.Migration.install_pgmq/1` creates the table, and so does
`PgQueue.child_specs/0` at boot when it is missing.

## Starting and stopping queues

```elixir
# run a queue the config doesn't, with any option of a queues: entry
:ok = PgQueue.start_queue("imports", concurrency: 5)

# stop running a queue, on this node only
:ok = PgQueue.stop_queue(:mailers, local_only: true)
```

A stopped queue claims nothing more; its running jobs finish and its messages
stay. With `notify: true` a start or stop reaches every node, unless
`local_only: true`. Without `notify: true` only the calling node changes.

With `notify: true`, a call in a transaction takes effect at the commit, on the
calling node too, and not at all on a rollback, so a queue can be created and
started in one transaction. A change on the calling node only is made at once.

Neither is stored: a node that restarts goes back to the queues in its config,
so use `pause_queue/1` for a stop that must outlast a deploy. Starting a queue
that already runs changes nothing, and neither does stopping one that doesn't.
`start_queue/2` returns `{:error, :unknown_queue}` for a queue pgmq does not
have (create it with `PgQueue.Pgmq.create/1`), and both return
`{:error, :not_running}` on a node without `PgQueue.child_specs/0`.

## Scheduled jobs

`crontab:` enqueues jobs on a schedule, the way `Oban.Plugins.Cron` does:

```elixir
config :pgqueue, PgQueue,
  crontab: [
    {"* * * * *", MyApp.MinuteWorker},
    {"0 * * * *", MyApp.HourlyWorker, args: %{report: "usage"}},
    {"0 3 * * MON-FRI", MyApp.NightlyWorker, queue: :maintenance, max_attempts: 1},
    {"@daily", MyApp.DailyWorker}
  ],
  timezone: "America/Sao_Paulo"
```

An entry is `{expression, worker}` or `{expression, worker, opts}`, where
`opts` takes `:args` plus the worker's `new/2` options (`:queue`,
`:max_attempts`, `:metadata`, `:ack`). Expressions have crontab(5)'s five fields
(names, ranges, steps and lists, and the `@hourly`-style nicknames; see
`PgQueue.Cron.Expression`) and are read in `timezone` (default `"Etc/UTC"`;
any other zone needs a time zone database). Each job carries `cron: true`
and `cron_expr` in its metadata.

Every node runs the scheduler. For each due entry it claims the minute in
the `cron_enqueuing` table (one row per entry name, created by
`PgQueue.Migration.install_pgmq/1`, so by `up/1` and `mix pgqueue.install`)
and enqueues the entry's job in the same transaction: the first node to
claim the minute enqueues it, the others find it taken and enqueue nothing,
and a failed enqueue gives the minute back. So the entry runs once per
minute however many nodes there are. The job is the worker's own (built by
its `new/2`), so the worker's `timeout/1`, `backoff/1` and `on_discard/2`
apply, and its retries run like any job's. A minute when no node runs is
skipped, not caught up.

A library can start a scheduler of its own instead of adding to the host's
crontab, for jobs it turns on at runtime:

```elixir
children = [{PgQueue.Cron, name: MyLib.Cron, crontab: [{"*/5 * * * *", MyLib.SyncWorker}]}]
```

## Extensions

A library built on the queue plugs in without the queue knowing about it:

```elixir
config :pgqueue, PgQueue, extensions: [MyLib.Extension]
```

A `PgQueue.Extension` can contribute children (started by
`PgQueue.child_specs/0` before the producers and notifier), LISTEN channels
`PgQueue.Notifier` dispatches to it, and pruning work for `PgQueue.Pruner`.
Its workers can react to a final discard with `on_discard/2`, which runs
before the message is archived (a raise leaves it claimed for redelivery).
`PgQueue.encode/1` / `decode/2` and `PgQueue.Pgmq.queue_table/1` /
`archive_table/1` are public for extensions that enqueue or query on their
own.

## Testing

The library ships its own suite against a test-only repo (it has no repo of
its own). It needs a local Postgres — `PGHOST`, `PGUSER` and `PGPASSWORD`
override the defaults in `config/test.exs` — and creates its `pgqueue_test`
database on first run:

```sh
mix test
```

Four scripts cover what the sandboxed suite cannot — committed transactions,
real clocks, a live producer and notifier, schedulers racing for a minute,
unique inserts racing each other and the acknowledgements of their
duplicates — against the same database unless `DATABASE_URL` names another:

```sh
mix run --no-start scripts/real_pgmq_smoke.exs
mix run --no-start scripts/real_producer_e2e.exs
mix run --no-start scripts/real_cron_e2e.exs
mix run --no-start scripts/real_unique_e2e.exs
```

In host apps, set `config :pgqueue, PgQueue, testing: :inline` to run jobs
synchronously at enqueue time, or use `PgQueue.Testing.assert_enqueued/1`
under `:manual`. `PgQueue.drain_queue/2` runs a queue's jobs synchronously
(with `with_scheduled: true`, gated and scheduled ones too).

[`DESIGN.md`](DESIGN.md) gives the design decisions and the modules behind
them. The full configuration reference is the "Configuration" section of
`PgQueue`'s docs; each module documents its own semantics.

## Roadmap

What PgQueue already does, and what comes next, roughly in order:

- [x] Thin wrapper over PGMQ
- [x] Workers with retries, backoff and per-attempt timeouts
- [x] Bulk inserts and `Ecto.Multi` steps
- [x] Archive, delete or self-acknowledge a completed job (`ack:`)
- [x] Strict FIFO per partition (`PgQueue.Chain`)
- [x] Queues created at runtime, matched by name prefix
- [x] LISTEN/NOTIFY wake-ups, with polling as the fallback
- [x] Scheduled jobs (`crontab:`)
- [x] Telemetry events and the `worker_logs` failure table
- [x] Extension hooks for libraries built on the queue
- [x] Inline and manual test modes
- [ ] **Unique jobs** — while a job with the same key counts, enqueuing
  another returns the existing job instead of adding a duplicate
- [ ] **Pausing queues** — stop and resume claiming on every node, with a
  pause that outlasts restarts and deploys
- [ ] **Claim heartbeat** — renew a job's claim while it runs, so a crashed
  node's jobs run again soon, however long the queue's jobs take
- [ ] **Inserts that never wait on each other** — with `notify: true`, a send
  no longer waits for another open transaction sending to the same queue
- [ ] **Scaling queues at runtime** — change a queue's concurrency without a
  deploy
- [ ] **Global concurrency limits** — cap a queue's running jobs across all
  nodes
- [ ] **Rate limits** — cap how many of a queue's jobs start per time window,
  across all nodes
- [ ] **Per-partition limits** — cap the running jobs per tenant or other key

[`CHANGELOG.md`](CHANGELOG.md) records what ships in each release.

## License

Copyright 2026 the PgQueue authors. Released under the Apache License 2.0;
see [`LICENSE`](LICENSE).

The vendored pgmq install script (`priv/sql/pgmq.sql`) is
[pgmq](https://github.com/pgmq/pgmq)'s own, under the PostgreSQL License; its
notice ships beside it in `priv/sql/LICENSE-pgmq`.

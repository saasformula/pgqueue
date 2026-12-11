# PgQueue design

The decisions behind PgQueue and why it was built this way, grouped by concern. Each concern names the modules that carry it out. [CLAUDE.md](CLAUDE.md) holds the full configuration reference and internal details.

## Packaging and configuration

`PgQueue`, `PgQueue.Config`

- **A pure library.** It has no OTP `mod:` and no repo of its own: the host adds `PgQueue.child_specs/0` after its repo. The host already owns the database and the supervision tree, and a second app would duplicate both.
- **The repo is a runtime atom.** There is no compile dependency on the host, so one build serves any app.
- **Few dependencies:** `ecto_sql`, `postgrex`, `jason` and `telemetry`, all already in a typical Ecto app. Replacing Oban shouldn't bring in a dependency tree of its own.
- **Config comes from app env and is read in one place.** `PgQueue.Config` holds every default. A GenServer option that is left out falls back to the configured value, so a process started by hand still follows the host's config. Config goes in app env, not repo `start_link` opts, because the notifier builds its LISTEN connection from `repo.config/0`, which never sees `start_link` opts.

## Storage: pgmq

`PgQueue.Pgmq`, `PgQueue.Migration`, `mix pgqueue.install`

- **pgmq does the queueing.** pgmq handles claiming (`FOR UPDATE SKIP LOCKED`), the visibility timeout and the delivery count (`read_ct`). `PgQueue.Pgmq` is only a thin client. It adds just what pgmq lacks: an Oban-style `status` and `meta` stamped on the archived row, and `snooze` (`set_vt` plus a `read_ct` rollback).
- **pgmq is vendored as pure SQL.** It is 100% pl/pgSQL and installs without `CREATE EXTENSION`, so it runs on a stock Postgres image. The installer splits the script into statements itself, because Ecto's Postgres adapter runs one statement per query. The install is atomic and idempotent, and runs from a migration or on its own.
- **A message is addressed by `msg_id` and `enqueued_at`.** A queue that is dropped and created again restarts its ids at 1, so an id alone could acknowledge the new queue's message.
- **Acks report whether they removed the message.** `delete/3` and `archive/5` return that, so a caller acking inside its own transaction can roll back when another execution got there first.
- **Frequent statements are prepared.** Claiming, sending and acking run as named prepared statements, one round trip each instead of two. Behind a pooler in transaction mode, which can't keep prepared statements, `prepared_statements: false` turns this off.

## Queues

`PgQueue.Initializer`, `PgQueue.Discovery`, `PgQueue.RuntimeQueues`, `PgQueue.Queues`

- **Configured queues are created at boot.** This happens synchronously, before any producer or the notifier starts, because pgmq can't send to a queue that doesn't exist. Listing queues in a migration is optional.
- **Runtime queues are matched by prefix, never created by pgqueue.** A `prefix:` entry covers queues created after boot (one per tenant, workflow or integration). Their owner may drop one at any moment, and creating it again would bring it back for good. So discovery starts a queue only if it exists, and that queue's producer and notifier create nothing.
- **Discovery uses a notify, with a scan as the fallback.** `Pgmq.create/1` sends a `pg_notify` with the new name, so with `notify: true` every instance picks the queue up within milliseconds. A scan every `queue_scan_interval` catches what the notify missed and stops queues that were dropped. Discovery keeps no list of its own: each scan reads its supervisor's children and the registry, so a restart can't start a queue twice.
- **Each runtime queue has its own restart budget.** A queue that keeps crashing stops alone (it is a temporary child), and the next scan starts it again. The other queues and the host's supervisors never notice.
- **Reads on a missing queue return nothing.** A dropped queue's producer just idles until discovery stops it.

## Delivery and execution

`PgQueue.Producer`, `PgQueue.Pruner`, `PgQueue`

- **Enqueueing can join the caller's transaction.** `insert/3,4` and `insert_all/3,4` are `Ecto.Multi` steps, so jobs commit with the rest of the work or not at all. `insert_all/2` sends consecutive jobs that share a queue and a delay as one batch. It batches only consecutive jobs, so each queue's ids follow the order given, which chains rely on.
- **Delivery is at least once.** A claimed message stays invisible for its queue's `job_timeout`, set globally or per queue entry (in ms; `:infinity` claims it for 3 days). If it is never acked, it is delivered again. Workers must be idempotent.
- **One producer per queue, one task per job.** The producer polls, and fills freed slots again as jobs finish. Jobs that finish together are refilled by one read, so a busy queue isn't held back by one claim per finished job. Each job runs in a monitored task under `PgQueue.TaskSupervisor`.
- **The task acks its own outcome** (`execute_claimed/2`). When the producer did the acking, a producer restart orphaned every in-flight result. Now only the death of a node can cause a duplicate run. The producer uses the completion report only to track capacity.
- **Acks are idempotent, and the first archive stamp wins.** If a task is killed before it acks, the producer's `:DOWN` handler applies a retryable error. That is safe even if the ack already happened. If the ack fails after a successful run, it is logged and the message is left for redelivery, not stamped as a failure.
- **Failures mean "try again later", never a crash.** A failed read counts as an empty read. A database blip at ack time leaves the message to be delivered again when its visibility timeout ends. A crash would only use up a supervisor's restart budget, and for a configured queue that budget is the host's.
- **Finished jobs are archived, then pruned** after `prune_max_age`.

## Job semantics

`PgQueue.Worker`, `PgQueue.Job`, `PgQueue.Snooze`

- **The API copies Oban's on purpose.** It has `use PgQueue.Worker`, `new/2`, `max_attempts`, and `perform/1` returning `:ok | {:error, _} | {:cancel, _} | {:discard, _} | {:snooze, _}`. Moving off Oban is mostly renames.
- **Attempts are pgmq's `read_ct`.** Retries back off exponentially with jitter, set by a per-worker `backoff:` shape or `backoff/1`. A snooze rolls `read_ct` back, so it doesn't count as an attempt.
- **A timeout kills the attempt.** With `timeout:`, the attempt runs in a linked task that is killed at the deadline and fails as `{:error, {:timeout, ms}}`. Keep it below `job_timeout`, or the message is delivered again while the first run is still going.
- **The ack choice applies only to completed jobs.** A completed job is archived by default. `ack: :delete` deletes it instead, and `ack: :ignore` leaves it to a worker that removes its own message in the transaction recording its work. The choice can be set per worker or per job and travels in the message, so the claimer doesn't need the worker module to honour it. Cancelled, discarded and undecodable jobs are always archived with their outcome, so they can still be inspected and chain holds work under every ack.
- **`on_discard/2` runs before the final ack.** If it raises, the message stays claimed and is delivered again, so the hook isn't lost.
- **Poison messages never crash a claimer.** An unknown worker name (renamed, or one only newer nodes have during a rolling deploy) fails through the normal retry path, so a newer node can still pick the job up. A message that can't be decoded at all is archived `discarded` when it is claimed. Dispatch then wakes itself, so a batch of poison messages doesn't leave capacity idle until the next poll.

## Ordering

`PgQueue.Chain`

- **Per-partition FIFO uses pgmq's FIFO machinery.** A chained job carries pgmq's `x-pgmq-group` header for its partition. On a `fifo: true` queue, the producer claims with `read_grouped_head`, which takes one in-flight message per group. Keep fifo queues for chains only: plain workers all share the default group, so they would run one at a time.
- **An execution gate stays as the policy layer and the backstop.** It applies `:hold` policies. It reads the queue table, so on plain queues retry backoffs and expired visibility timeouts can't reorder a partition.
- **Chain options are checked at compile time.** A mistyped option fails the worker's compilation instead of failing at the first insert or being silently ignored.

## Wake-ups

`PgQueue.Notifier`

- **Polling is the source of truth; LISTEN/NOTIFY is an opt-in speed-up.** With `notify: true`, pgmq's throttled per-queue insert trigger and explicit wakes nudge the producer, so jobs start within milliseconds. A lost notify costs at most one poll interval.
- **The notifier repairs its own triggers.** A crash or failover empties pgmq's unlogged throttle table. So once a minute, one query finds covered queues that lost their trigger or throttle row and turns notify back on for them. The notifier also nudges each producer once its LISTEN starts, for jobs inserted before the trigger existed.

## Scheduling

`PgQueue.Cron`, `PgQueue.Cron.Expression`

- **Every node schedules, and the database picks the winner.** Each minute, for each due entry, every node claims the minute in `cron_enqueuing` with an upsert and enqueues the entry's job in the same transaction. Concurrent schedulers queue up on the row lock, and the losers enqueue nothing. A failed send rolls the claim back, so another node can still take the minute. There is no leader election, and any node can die without stopping the schedule.
- **The scheduled job is the entry's own worker job.** So the worker's timeout, backoff, `on_discard/2`, telemetry, `worker_logs` and chain group all apply, and retries and snoozes run normally. As in Oban, two minutes' runs can overlap.
- **`cron_enqueuing` is state, not history.** It holds one row per entry, overwritten each minute.
- **Missed minutes are skipped, not caught up.** Expressions follow POSIX cron: when both day fields are restricted, a day matching either one runs (unlike Oban).
- **A library can run its own scheduler** (`{PgQueue.Cron, name:, crontab:}`) instead of adding to the host's crontab.

## Observability

`PgQueue.WorkerLog`, `PgQueue.WorkerLog.Maintenance`

- **Telemetry is always on.** It uses Oban's event shape (`[:pgqueue, :job, :start | :stop | :exception]`), emitted from the job's own process.
- **`worker_logs` stores names, never data.** Each non-ok result or raise gets a row with the worker, queue, attempt, result kind, error kind and tenant code. It never stores the error message or the args, which may contain personal data.
- **Logging a failure never fails the job.** The row is written after `perform/1` returns, in its own transaction (a savepoint inside the caller's), so a job's rollback can't erase it. A failed write is logged, not raised.
- **Old rows are removed by dropping partitions.** The table is partitioned by month. A scheduled job on the 14th of each month drops every month before the current one and creates partitions for this year and next.

## Extensibility

`PgQueue.Extension`

- **Libraries plug in, and the queue knows nothing about them.** An extension can add supervised children, LISTEN channels and pruning work. Its workers can react to a final discard with `on_discard/2`. Anything beyond jobs lives in such libraries, which keeps pgqueue a plain job queue.
- **Encoding and table names are public:** `encode/1`, `decode/2`, `queue_table/1` and `archive_table/1`, for extensions that enqueue or query on their own.

## Testing

`PgQueue.Testing`

- **Host tests need no running queue.** `testing: :inline` runs jobs at insert time. `:manual` keeps them for `assert_enqueued/1`. Neither mode starts producers, the notifier or the scheduler. `drain_queue/2` runs a queue's jobs synchronously.
- **What the sandbox can't show runs as scripts.** The `scripts/real_*.exs` scripts cover committed transactions, real clocks, a live producer and notifier, and schedulers racing for the same minute, against a real database. Each script cleans up its rows before and after it runs, because the test suite shares that database.

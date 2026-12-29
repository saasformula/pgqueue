# PgQueue design

What each module is responsible for, then the decisions behind PgQueue's design.

## Responsibilities

| Module | Responsible for |
|---|---|
| `PgQueue` | The public API: enqueueing (`insert`, `insert_all` and their `Ecto.Multi` steps), running a claimed job and acking its outcome, pausing, starting and stopping queues, `drain_queue/2`, telemetry, and `child_specs/0`, the tree the host supervises |
| `PgQueue.Config` | Reading `config :pgqueue, PgQueue`, and every default |
| `PgQueue.Pgmq` | Calls to pgmq's SQL functions, plus what pgmq lacks: the archive stamp, snooze, renewing and releasing a claim, the queue-created notify, the notify triggers and the unique insert |
| `PgQueue.Migration` | Installing the vendored pgmq and the `cron_enqueuing` and `paused_queues` tables, creating and dropping queues, building unique-job indexes on existing queues, and creating `worker_logs` |
| `PgQueue.Initializer` | Creating the configured queues at boot, and with them `paused_queues` when it is missing |
| `PgQueue.Producer` | Claiming one queue's jobs and running each in its own task, within the queue's concurrency, and handing back those still running when it shuts down |
| `PgQueue.Heartbeat` (internal) | Renewing a running job's claim |
| `PgQueue.Worker` | The worker behaviour and `use` macro: options, `new/2`, `backoff/1`, `timeout/1` and `on_discard/2` |
| `PgQueue.Job` | The job struct |
| `PgQueue.Unique` | Unique jobs: checking the options, computing a job's key, and deciding which jobs count as duplicates |
| `PgQueue.Pruner` | Deleting archived jobs older than `prune_max_age`, and running each extension's pruning |
| `PgQueue.Queues` (internal) | Parsing the `queues:` config into exact entries, each naming one queue, and prefix entries, each covering the runtime queues whose name starts with its prefix |
| `PgQueue.QueueManager` (internal) | Which queues run on this node: starting the configured ones, `start_queue/2` and `stop_queue/2` here and from other nodes, and starting again a queue that crashed too often |
| `PgQueue.Discovery` | Finding the runtime queues that match a prefix entry and those that were dropped, for the queue manager to start and stop, and creating `paused_queues` when it is missing |
| `PgQueue.LocalQueues` (internal) | Supervising this node's queues, their manager and discovery, and owning the manager's table |
| `PgQueue.Pause` (internal) | The `paused_queues` table: pausing and resuming one queue or all, and waking its producers on resume |
| `PgQueue.Chain` | Strict FIFO per partition: the group header, the execution gate and `:hold` policies |
| `PgQueue.Snooze` | How long a gated job snoozes |
| `PgQueue.Notifier` | LISTEN/NOTIFY: waking producers, passing new queues to discovery and other nodes' starts and stops to the queue manager, repairing triggers and handing extension channels to their extension |
| `PgQueue.Cron` | The scheduler: claiming each minute and enqueueing the due entries |
| `PgQueue.Cron.Expression` | Parsing cron expressions and matching them against a time |
| `PgQueue.WorkerLog` | The `worker_logs` table and writing its rows |
| `PgQueue.WorkerLog.Maintenance` | Dropping past `worker_logs` partitions and creating upcoming ones |
| `PgQueue.Extension` | The behaviour a library implements to plug in |
| `PgQueue.Testing` | Test helpers: switching testing modes and asserting on enqueued jobs |

## Design decisions

Grouped by concern. Each decision gives its reason and ends with the modules behind it.

### Packaging and configuration

- **A pure library.** The host adds `PgQueue.child_specs/0` after its repo and names that repo in config, as a runtime atom, so pgqueue has no compile dependency on the host. (`PgQueue`, `PgQueue.Config`)
- **Few dependencies:** `ecto_sql`, `postgrex`, `jason` and `telemetry`, all already in a typical Ecto app. (`mix.exs`)
- **The repo is configured through app env, not `start_link` opts.** The notifier builds its LISTEN connection from `repo.config/0`, which never sees `start_link` opts. (`PgQueue.Notifier`)

### Storage: pgmq

- **pgmq does the queueing.** pgmq handles claiming (`FOR UPDATE SKIP LOCKED`), the visibility timeout and the delivery count (`read_ct`). `PgQueue.Pgmq` adds only what pgmq lacks: an Oban-style `status` and `metadata` stamped on the archived message, `snooze` (`set_vt` plus a `read_ct` rollback), and `renew` and `release` for a running job's claim. (`PgQueue.Pgmq`)
- **pgmq is vendored as pure SQL.** It installs without `CREATE EXTENSION`, so it runs on a stock Postgres image. The installer splits the script into statements itself, because Ecto's Postgres adapter runs one statement per query. The install is atomic and idempotent, and runs from a migration or on its own. (`PgQueue.Migration`, `mix pgqueue.install`)
- **A message is addressed by `msg_id` and `enqueued_at`.** A queue that is dropped and created again restarts its ids at 1, so an id alone could acknowledge the new queue's message. (`PgQueue.Pgmq`, `PgQueue`)
- **Acks report whether they removed the message.** `delete/3` and `archive/5` return that, so a caller acking inside its own transaction can roll back when another execution got there first. (`PgQueue.Pgmq`)
- **A job is archived with its outcome, in one statement.** `archive/5` stamps the outcome on the queued message and passes it to `pgmq.archive` in the same statement, so a process killed at any point can't leave an archived job without a status, which a chain's hold would miss. Two statements in a transaction would be as safe, for three more round trips per job (the second statement, `BEGIN` and `COMMIT`). Copying `pgmq.archive`'s SQL would write less, but would tie pgqueue to the columns of one pgmq version, and a host may have installed another. Only when the message is already gone does a second statement run, to stamp one archived elsewhere without a status. (`PgQueue.Pgmq`)
- **Frequent statements are prepared.** Claiming, sending and acking run as named prepared statements, one round trip each instead of two. Behind a pooler in transaction mode, which can't keep prepared statements, `prepared_statements: false` turns this off. (`PgQueue.Pgmq`)
- **A snooze is one statement.** `snooze/4` rolls `read_ct` back and passes the message to `pgmq.set_vt` in the same statement, so a process killed at any point can't leave a job rescheduled but an attempt short. It calls `pgmq.set_vt` instead of copying its SQL, because a host may have installed another pgmq version. (`PgQueue.Pgmq`)

### Queues

- **Configured queues are created at boot.** This happens synchronously, before any producer or the notifier starts, because pgmq can't send to a queue that doesn't exist. Listing queues in a migration is optional. (`PgQueue.Initializer`, `PgQueue`, `PgQueue.Migration`)
- **Queue names pgqueue can't acknowledge are refused up front.** pgmq accepts names such as `"My_Queue"` and `"my-queue"`, but an ack needs the table's name, which `safe_name!/1` refuses to build from them, so a job there would run again and again. The `queues:` config, a crontab entry, `new/2` and the insert functions raise on them instead. The `PgQueue.Pgmq` functions that work on such a queue still do, so a host can empty or drop one. (`PgQueue.Queues`, `PgQueue.Worker`, `PgQueue`)
- **Runtime queues are matched by prefix, never created by pgqueue.** A `prefix:` entry covers queues created after boot (one per tenant, workflow or integration). Their owner may drop one at any moment, and creating it again would bring it back for good. So discovery starts a queue only if it exists. (`PgQueue.Queues`, `PgQueue.Discovery`)
- **Discovery uses a notify, with a scan as the fallback.** `Pgmq.create/1` sends a `pg_notify` with the new name, so with `notify: true` every instance picks the queue up within milliseconds. The scan, every `queue_scan_interval`, also stops queues that were dropped. Discovery keeps no list of its own: each scan asks the queue manager what runs, so a restart can't start a queue twice. (`PgQueue.Pgmq`, `PgQueue.Notifier`, `PgQueue.Discovery`)
- **Each queue has its own restart budget**, configured or not. One that keeps crashing stops alone, without spending the host's budget, and is started again within `queue_scan_interval`. (`PgQueue.QueueManager`, `PgQueue.LocalQueues`)
- **One process starts and stops every queue.** The configured queues, the ones discovery finds, `start_queue/2`, `stop_queue/2` and other nodes' signals all go through it, so a scan can't undo a stop. What should run is kept in a table its supervisor owns, so a stop also holds when the manager, discovery or a producer crashes. The queues start before the notifier, so that its crash doesn't restart them under a host's `:rest_for_one`. (`PgQueue.QueueManager`, `PgQueue.LocalQueues`)
- **A stopped queue finishes its running jobs.** Its producer claims nothing more and exits after the last one. If the node shuts down first, they are handed back like any other running job. If the queue is started again first, the same producer carries on, so it never exceeds its concurrency. (`PgQueue.Producer`, `PgQueue.QueueManager`)
- **A start or stop is not stored**, as in free Oban: the config says what a node runs, and a restart goes back to it. It reaches the other nodes as a notification, so only with `notify: true`. The calling node waits for its own notification too, instead of making the change first: Postgres delivers them to every node in the order of the commits, so calls that cross leave all nodes the same, and one made in a transaction happens at the commit or not at all. Should it not hear its own within 5 seconds, its connection being down, it makes the change anyway. A node ignores a signal it doesn't know, which a newer version may send during a rolling deploy. (`PgQueue.QueueManager`, `PgQueue.Notifier`)
- **Reads on a missing queue return nothing.** A dropped queue's producer just idles until discovery stops it. (`PgQueue.Pgmq`, `PgQueue.Producer`)
- **A pause is a row, read by the claim itself.** Every producer's claim asks for no messages while its queue is in `paused_queues`. So a pause needs no message to reach the other nodes, costs no extra round trip, and also holds on nodes started later and across restarts and deploys. Jobs already running finish, and enqueueing still works. A resume deletes the row and notifies the queue's channel, so with `notify: true` every node claims again at once. Pausing all queues adds a row for each existing one, so one can still be resumed alone; a queue created later isn't paused. (`PgQueue.Pause`, `PgQueue.Pgmq`, `PgQueue.Producer`)

### Delivery and execution

- **Enqueueing can join the caller's transaction.** `insert/3,4` and `insert_all/3,4` are `Ecto.Multi` steps, so jobs commit with the rest of the work or not at all. `insert_all/2` batches only runs of consecutive jobs that share a queue and a delay, so each queue's ids follow the order given, which chains rely on. (`PgQueue`)
- **Delivery is at least once.** A claimed message stays invisible for its queue's `job_timeout`, set globally or per queue entry (in ms; `:infinity` claims it for 3 days). (`PgQueue.Producer`, `PgQueue.Queues`)
- **A heartbeat separates how long a job may run from how soon it is recovered.** Without one, a claim must outlast the queue's longest job, and a dead node's jobs wait that long. With a `heartbeat`, a process linked to the job's renews its claim for another `job_timeout` each time, so a short claim lasts as long as the job and lapses soon after its node dies. The job stops it, and waits for it, before applying its outcome, so no renewal can undo a retry's backoff. A heartbeat that isn't shorter than the claim would let the job run twice, so the config and `start_queue/2` refuse it. They refuse one with `job_timeout: :infinity` too, which would still leave a dead node's jobs waiting 3 days. Renewals go through the host's pool, so jobs that together hold every connection starve them, and their claims lapse. (`PgQueue.Heartbeat`, `PgQueue.Queues`, `PgQueue.QueueManager`)
- **A shutdown hands the running jobs back.** The producer kills them first, so none can ack a message another node has taken by then. It then makes their messages visible, takes back the attempt and notifies the queue. A job whose outcome was already applied keeps it. The producer traps exits only for this, so it still goes down with the registry, which would otherwise come back without its name. A producer that crashes leaves its jobs running, since they ack themselves, and so does one whose queue was dropped, since there is no message left to hand back. (`PgQueue.Producer`, `PgQueue.Pgmq`, `PgQueue.QueueManager`)
- **A claim is renewed or released only by its owner.** Both match the message's `read_ct` as well as its `msg_id` and `enqueued_at`, so a message claimed again since is left alone. (`PgQueue.Pgmq`)
- **One producer per queue, one task per job.** The producer polls, and fills freed slots again as jobs finish. A finished job queues the producer one wake-up, unless one is already waiting, so jobs that finish together are refilled by one read. A busy queue isn't held back by one claim per finished job, each for the few slots freed since the last. (`PgQueue.Producer`)
- **The task acks its own outcome** (`execute_claimed/3`). When the producer did the acking, a producer restart orphaned every in-flight result. Now only the death or the shutdown of a node can cut an ack off and cause a duplicate run. The producer uses the completion report only to track capacity. (`PgQueue`, `PgQueue.Producer`)
- **Acks are idempotent, and the first archive stamp wins.** So the producer's `:DOWN` handler can apply a retryable error to a task killed before it acks, even if the ack already happened. If the ack fails after a successful run, it is logged and the message is left for redelivery, not stamped as a failure. (`PgQueue`, `PgQueue.Producer`, `PgQueue.Pgmq`)
- **Failures mean "try again later", never a crash.** A failed read counts as an empty read. A crash would only use up the queue's restart budget, leaving it down until the manager's next check. (`PgQueue.Producer`)
- **Finished jobs are archived, then pruned** after `prune_max_age`. (`PgQueue.Pruner`)

### Job semantics

- **The API copies Oban's on purpose.** It has `use PgQueue.Worker`, `new/2`, `max_attempts`, and `perform/1` returning `:ok | {:error, _} | {:cancel, _} | {:discard, _} | {:snooze, _}`. Moving off Oban is mostly renames. (`PgQueue.Worker`, `PgQueue.Job`)
- **Attempts are pgmq's `read_ct`.** Retries back off exponentially with jitter, set by a per-worker `backoff:` shape or `backoff/1`. A snooze rolls `read_ct` back, so it doesn't count as an attempt. (`PgQueue`, `PgQueue.Worker`, `PgQueue.Pgmq`)
- **A timeout kills the attempt.** With `timeout:`, the attempt runs in a linked task and fails as `{:error, {:timeout, ms}}` at the deadline. On a queue without a heartbeat, keep it below `job_timeout`, or the message is delivered again while the first run is still going. (`PgQueue`, `PgQueue.Worker`)
- **The ack choice applies only to completed jobs.** A completed job is archived by default. `ack: :delete` deletes it instead, and `ack: :ignore` leaves it to a worker that removes its own message in the transaction recording its work. The choice can be set per worker or per job and travels in the message, so the claimer doesn't need the worker module to honour it. Cancelled and discarded jobs are always archived with their outcome, so they can still be inspected and chain holds work under every ack. (`PgQueue`, `PgQueue.Worker`, `PgQueue.Job`)
- **`on_discard/2` runs before the final ack.** If it raises, the message stays claimed and is delivered again. (`PgQueue`, `PgQueue.Worker`)
- **Poison messages never crash a claimer.** An unknown worker name (renamed, or one only newer nodes have during a rolling deploy) fails through the normal retry path, so a newer node can still pick the job up. A message that can't be decoded at all is archived `discarded` when it is claimed. Dispatch then wakes itself, so a batch of poison messages doesn't leave capacity idle until the next poll. (`PgQueue`, `PgQueue.Producer`)

### Unique jobs

- **Uniqueness is enforced by an index, not a lock and a query.** Each queue table has a partial unique index on the job's key, so a unique insert is one `INSERT ... ON CONFLICT DO NOTHING` that returns the job holding the key. Concurrent inserts of one key can't both succeed. Oban's open-source engine checks with locks and queries instead, and its docs warn that it can let a duplicate through. (`PgQueue.Pgmq`, `PgQueue.Unique`)
- **A queued job always holds its key, however old.** Oban lets a duplicate through once the queued job is older than `period`; here `period` only bounds finished jobs. (`PgQueue.Unique`)
- **Finished jobs count from the archive.** A partial index on the archive finds them within `period`, and `prune_max_age` bounds even `period: :infinity`. A holder can be archived while an insert waits on it, so a second statement in the same transaction withdraws the new job when that happened. (`PgQueue.Pgmq`)
- **Counting completed jobs needs them archived.** A job completed under `ack: :delete` or `ack: :ignore` leaves no row, so states that count completed jobs refuse those acks, when the worker compiles and again at insert. (`PgQueue.Unique`, `PgQueue.Worker`)
- **`insert_all` inserts each unique job on its own,** in order and inside its transaction, between the batches of the other jobs. So a duplicate later in the same list is caught, like one enqueued before. Two calls that share keys in different orders can deadlock; the one Postgres rolls back runs again, alone, unless it is in the caller's transaction, which only the caller can retry. Calls hold a shared advisory lock that such a rerun takes exclusively, so calls that don't deadlock never wait for each other on it. (`PgQueue`, `PgQueue.Pgmq`)
- **The key format must stay stable.** It is a UUIDv8 made from the SHA-256 of the covered fields as canonical JSON, carried in the `x-pgqueue-unique` header; changing it would let every queued job be duplicated once. (`PgQueue.Unique`)
- **Every queue gets the indexes when it is created.** Queues created before unique jobs existed get them at boot, or from a migration that builds them concurrently, without blocking writes. (`PgQueue.Pgmq`, `PgQueue.Migration`)

### Ordering

- **Per-partition FIFO uses pgmq's FIFO machinery.** A chained job carries pgmq's `x-pgmq-group` header for its partition. On a `fifo: true` queue, the producer claims with `read_grouped_head`, which takes one in-flight message per group. Keep fifo queues for chains only: plain workers all share the default group, so they would run one at a time. (`PgQueue.Chain`, `PgQueue.Pgmq`, `PgQueue.Producer`)
- **An execution gate stays as the policy layer and the backstop.** It applies `:hold` policies. It reads the queue table, so on plain queues retry backoffs and expired visibility timeouts can't reorder a partition. (`PgQueue.Chain`, `PgQueue.Snooze`)
- **Chain options are checked when the worker compiles.** (`PgQueue.Chain`)

### Wake-ups

- **Polling is the source of truth; LISTEN/NOTIFY is an opt-in speed-up.** With `notify: true`, pgmq's throttled per-queue insert trigger and explicit wakes nudge the producer, so jobs start within milliseconds. A lost notify costs at most one poll interval. (`PgQueue.Notifier`, `PgQueue.Producer`)
- **A freed slot and a new message wake the producer the same way.** Both queue the producer's own wake-up behind the results already in its inbox, unless one is already waiting (`queue_claim/1`): that one reads for every free slot when it comes up, the new messages included. Reading at the notifier's wake-up as well made two reads where one would do. Measured against a separate path that read at once when no wake-up was waiting, this one did as well on throughput and kept the time from insert to start steadier when the producer keeps up. (`PgQueue.Producer`)
- **The notifier repairs its own triggers.** A crash or failover empties pgmq's unlogged throttle table. So once a minute, one query finds covered queues that lost their trigger or throttle row and turns notify back on for them. The notifier also nudges each producer once its LISTEN starts, for jobs inserted before the trigger existed. (`PgQueue.Notifier`, `PgQueue.Pgmq`)

### Scheduling

- **Every node schedules, and the database picks the winner.** Each minute, for each due entry, every node claims the minute in `cron_enqueuing` with an upsert and enqueues the entry's job in the same transaction. Concurrent schedulers queue up on the row lock, and the losers enqueue nothing. A failed send rolls the claim back, so another node can still take the minute. With no leader, any node can die without stopping the schedule. (`PgQueue.Cron`)
- **The scheduled job is the entry's own worker job.** So the worker's timeout, backoff, `on_discard/2`, telemetry, `worker_logs` and chain group all apply, and retries and snoozes run normally. As in Oban, two minutes' runs can overlap, unless the worker is unique: a minute whose job's key is held is claimed and enqueues nothing new. (`PgQueue.Cron`)
- **`cron_enqueuing` is state, not history.** It holds one row per entry, overwritten each minute. (`PgQueue.Cron`, `PgQueue.Migration`)
- **Missed minutes are skipped, not caught up.** Expressions follow POSIX cron: when both day fields are restricted, a day matching either one runs (unlike Oban). (`PgQueue.Cron`, `PgQueue.Cron.Expression`)
- **A library can run its own scheduler** (`{PgQueue.Cron, name:, crontab:}`) instead of adding to the host's crontab. (`PgQueue.Cron`)

### Observability

- **Telemetry is always on.** It uses Oban's event shape (`[:pgqueue, :job, :start | :stop | :exception]`), emitted from the job's own process. (`PgQueue`)
- **`worker_logs` stores names, never data.** Each non-ok result or raise gets a row with the worker, queue, attempt, result kind, error kind and tenant code, but no error message or args, which may contain personal data. (`PgQueue.WorkerLog`)
- **Logging a failure never fails the job.** The row is written after `perform/1` returns, in its own transaction (a savepoint inside the caller's), so a job's rollback can't erase it. A failed write is logged, not raised. (`PgQueue.WorkerLog`)
- **Old rows are removed by dropping partitions.** On the 14th of each month a scheduled job drops every month before the current one and creates partitions for this year and next. (`PgQueue.WorkerLog.Maintenance`, `PgQueue.WorkerLog`)

### Extensibility

- **Libraries plug in, and the queue knows nothing about them.** An extension can add supervised children, LISTEN channels and pruning work. Its workers can react to a final discard with `on_discard/2`. (`PgQueue.Extension`, `PgQueue.Worker`)
- **Encoding and table names are public:** `encode/1`, `decode/2`, `queue_table/1` and `archive_table/1`, for extensions that enqueue or query on their own. (`PgQueue`, `PgQueue.Pgmq`)

### Testing

- **Host tests need no running queue.** `testing: :inline` runs jobs at insert time. `:manual` keeps them for `assert_enqueued/1`. `drain_queue/2` runs a queue's jobs synchronously. (`PgQueue.Testing`, `PgQueue`)
- **What the sandbox can't show runs as scripts.** The `scripts/real_*.exs` scripts cover committed transactions, real clocks, a live producer and notifier, schedulers racing for the same minute, and unique inserts racing each other, against a real database. Each script cleans up its rows before and after it runs, because the test suite shares that database. (`scripts/`)

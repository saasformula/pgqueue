# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project
follows [Semantic Versioning](https://semver.org/).

## [Unreleased]

### Added

- Oban-style unique jobs (`PgQueue.Unique`): `unique:` on a worker or per job
  keeps a duplicate from being enqueued while a job with its key is queued,
  or finished within `period`. `insert/2` returns the job holding the key,
  with `conflict?: true`; `insert_all/2`, Multi steps and cron entries do the
  same. Enforced by a partial unique index per queue, which every queue gets
  when it is created. Queues created by an earlier version get theirs at
  the next boot if the config names them, or without holding their writes
  from a migration calling `PgQueue.Migration.up_unique_indexes/1` with
  `concurrently: true`. Queues created at runtime, which a `prefix:` entry
  covers, don't get theirs at boot: drain each one and create it again
  before sending it unique jobs, which raise until then.
- `on_cancel/2`, an optional worker callback that runs when a job returns
  `{:cancel, reason}`, right before its message is archived `cancelled`.

### Changed

- **Breaking:** `discarded` is now only for jobs the queue gives up on: those
  out of attempts, and messages it cannot decode. A job gives up on itself with
  `{:cancel, reason}`. Returning `:discard` or `{:discard, reason}` is
  deprecated, as in Oban: it logs a warning and the job is archived `cancelled`,
  so `on_cancelled:` chain policies and `:cancelled` unique states apply to it.
  Telemetry and `worker_logs` report it as a cancel too.
- **Breaking:** the outcome of a job out of attempts no longer has `attempts`;
  the archived message's `read_ct` is the same number.
- Snoozing a job takes one round trip to Postgres instead of three.

### Fixed

- A snoozed job never loses an attempt. The snooze rescheduled the job, then
  gave back the attempt with a second statement, so a job whose process was
  killed between the two, as when its node shut down, had used one up. A
  `PgQueue.Chain` job waiting for the one before it snoozes again and again,
  so it was the likeliest to be hit. Both are now one statement.

## [0.3.0] - 2026-12-23

### Added

- `PgQueue.pause_queue/1` and `resume_queue/1` stop and restart claiming on
  every node, with `queue_paused?/1` and `paused_queues/0` to inspect it. The
  pause is kept in a new `paused_queues` table, created at boot when missing
  or by running `PgQueue.Migration.install_pgmq/1` again.
- `PgQueue.pause_all_queues/0` and `resume_all_queues/0` do the same for every
  queue that exists at that moment, those created at runtime included.
- `PgQueue.start_queue/2` runs a queue the config doesn't, with its own
  `concurrency:` and other entry options, and `stop_queue/2` stops running
  one once its running jobs finish. Both reach every node with `notify: true`,
  at the commit when called in a transaction, or this node only with
  `local_only: true`, and last until the node restarts.

### Changed

- **Breaking:** `meta` is now `metadata`: the `PgQueue.Job` field, the option
  of `new/2` and of a `crontab:` entry, the `PgQueue.Chain` source
  (`by: [metadata: :source_id]`), and the outcome in what
  `PgQueue.Pgmq.archived/1` and `archived_matching/3` return. The former name
  raises as an option or a source. Messages still store both under `"meta"`
  and `"__pgqueue_meta"`, so jobs already queued or archived need no
  migration, nodes on both versions can share a queue, and a pattern given to
  `queued_matching/3` or `archived_matching/3` keeps `"meta"`.
- Each configured queue now runs under a supervisor of its own, as queues
  created at runtime do. One whose producer keeps crashing stops alone and is
  started again within `queue_scan_interval`; its crashes no longer count
  against the host's supervisor, so they no longer restart the host's tree.
  `PgQueue.child_specs/0` returns one child for all the queues in place of a
  `PgQueue.Producer` per configured queue.
- Archiving a finished job takes one round trip to Postgres instead of three.
  Against a local database, archiving alone ran about twice as fast.

### Fixed

- A job is never archived without its outcome. The outcome was written onto
  the archived message by a second statement, so a job whose process was
  killed between the two, as when its node shut down, stayed in the archive
  with no status: `PgQueue.Pgmq.archived/1` reported `status: nil`, and a
  `PgQueue.Chain` with `on_cancelled: :hold` or `on_discarded: :hold` let the
  next job of the partition run. Moving the message and writing its outcome
  are now one statement. Rows already archived without a status stay as they
  are.
- A queue name pgqueue cannot acknowledge jobs under is now refused. pgmq
  accepts names such as `"My_Queue"` or `"my-queue"`, so jobs on such a queue
  were enqueued and run, but acknowledging them raised: each job stayed on
  the queue and ran again every time its visibility timeout ended, past its
  `max_attempts`. A name must be a lowercase letter, then lowercase letters,
  digits and `_`, 47 characters at most. Any other raises an `ArgumentError`:
  in a `queues:` entry, or as its `prefix:`, when the queues are started; in
  a `crontab:` entry when the scheduler starts; in `use PgQueue.Worker` when
  the worker compiles; and when a job is built (`new/2`) or inserted
  (`insert/2`, `insert_all/2`), under the testing modes too.

  A host that configures such a queue must rename it before upgrading, or it
  will not start. pgmq lowercases table names, so `my_queue` reads the
  messages already on `"My_Queue"` (never drop `"My_Queue"` afterwards: the
  two names share their tables). For other names, move the waiting messages
  to the new queue. The functions of `PgQueue.Pgmq` that worked on such a
  queue still do.

## [0.2.1] - 2026-12-17

### Fixed

- Sending a message no longer waits for another transaction sending to the
  same queue. pgmq's insert trigger updated the queue's throttle row on
  every insert, so once the throttle interval had passed, every insert
  waited for the transaction holding that row to commit, only to find the
  interval no longer passed. pgqueue now installs, over pgmq's, a version
  that skips the row while another transaction holds it; that transaction
  notifies when it commits. Producers are still woken at most once per
  throttle interval. Existing installs get it from `install_pgmq/1`.

## [0.2.0] - 2026-12-17

The producer is optimized for bursts of jobs and spends far fewer database
reads on them:

- When many jobs finish at once, the producer replaces them all with one
  read. It used to make one read per finished job.
- When jobs are enqueued while that read is still waiting to run, the
  notification adds no read of its own: the waiting read picks up the new
  jobs too.

Every read spared is a round trip to Postgres that the next jobs no longer
wait behind, so a burst clears faster.

### Changed

- A busy producer claims far more jobs per read. A finished job used to
  queue the producer a wake-up of its own, and each wake-up read for the
  one or two slots freed since the last read, while the results behind it
  waited with their slots idle. Now the producer keeps at most one wake-up
  waiting, and results that arrive meanwhile only free their slots, so one
  read claims for all of them. On a Mergefold workflow benchmark, reads went
  from about 3 jobs to about 34, and throughput rose 22%.
- A wake-up from the notifier now queues the producer's own wake-up, like
  a finished job, instead of reading at once. A wake-up already waiting
  reads for every free slot when it comes up, the new messages included, so
  reading at the notifier's wake-up as well made two reads where one would
  do. With a notification per insert (`notify_throttle_ms: 0`), 4 slots and
  jobs that do nothing, each read claimed 1.25 jobs instead of 1.14, and
  throughput rose 6%. With fewer notifications or 2 slots, nothing changed
  beyond noise.

## [0.1.1] - 2026-12-16

### Fixed

- A claimed message whose `"ack"` mode is not recognized is no longer
  destroyed at claim time. `decode/2` read it with
  `String.to_existing_atom/1`, which raised on a mode with no live atom —
  archiving the message `discarded` as undecodable, so a rolling deploy
  could permanently drop a valid job enqueued by a newer node — and let a
  stray value pass as whatever atom happened to be loaded. An unrecognized
  ack now decodes as `:invalid`, and the job fails
  `{:error, {:unknown_ack, :invalid}}` through the ordinary retry/discard
  path, like an unknown worker, instead of running under acknowledgement
  semantics the node cannot honor.

## [0.1.0] - 2026-12-11

First release on hex.pm. Requires Elixir 1.18 or later.

- Oban-style workers (`PgQueue.Worker`) backed by pgmq, running on stock
  PostgreSQL from a vendored pure-SQL pgmq install (no `CREATE EXTENSION`).
- `PgQueue.insert/1` and `PgQueue.insert_all/2`, which batches consecutive
  jobs for the same queue into one send; `insert/3,4` and `insert_all/3,4`
  add the insert as an `Ecto.Multi` step.
- Retries with backoff, per-attempt timeouts, `{:cancel, _}`, `{:discard, _}`
  and attempt-neutral `{:snooze, _}`; on completion, archive, delete, or
  leave the message to the worker (`ack: :archive | :delete | :ignore`).
- Strict per-partition FIFO chains (`PgQueue.Chain`) on `fifo: true` queues.
- Runtime queues discovered by name prefix (`PgQueue.Discovery`).
- LISTEN/NOTIFY wake-ups with polling as a fallback (`PgQueue.Notifier`).
- Cron scheduling with one run per minute across nodes (`PgQueue.Cron`).
- Telemetry events per job and a `worker_logs` failure table, partitioned by
  month.
- Inline and manual test modes with `assert_enqueued` helpers.

[Unreleased]: https://github.com/saasformula/pgqueue/compare/v0.3.0...HEAD
[0.3.0]: https://github.com/saasformula/pgqueue/compare/v0.2.1...v0.3.0
[0.2.1]: https://github.com/saasformula/pgqueue/compare/v0.2.0...v0.2.1
[0.2.0]: https://github.com/saasformula/pgqueue/compare/v0.1.1...v0.2.0
[0.1.1]: https://github.com/saasformula/pgqueue/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/saasformula/pgqueue/releases/tag/v0.1.0

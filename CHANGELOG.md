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
  the next boot, or without holding their writes from a migration calling
  `PgQueue.Migration.up_unique_indexes/1` with `concurrently: true`.

### Changed

- A busy producer claims far more jobs per read. A finished job used to
  queue the producer a wake-up of its own, and each wake-up read for the
  one or two slots freed since the last read, while the results behind it
  waited with their slots idle. Now the producer keeps at most one wake-up
  waiting, and results that arrive meanwhile only free their slots, so one
  read claims for all of them. On a Mergefold workflow benchmark, reads went
  from about 3 jobs to about 34, and throughput rose 22%.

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

[Unreleased]: https://github.com/saasformula/pgqueue/compare/v0.1.1...HEAD
[0.1.1]: https://github.com/saasformula/pgqueue/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/saasformula/pgqueue/releases/tag/v0.1.0

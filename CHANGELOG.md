# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project
follows [Semantic Versioning](https://semver.org/).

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

[0.1.0]: https://github.com/saasformula/pgqueue/releases/tag/v0.1.0

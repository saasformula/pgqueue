# PgQueue App Guidelines

Dependency-light background-job library (namespace `PgQueue.*`) backed by [pgmq](https://github.com/pgmq/pgmq), in the spirit of Oban but self-contained; first used to replace Oban in `helpdesk`. The workflow engine built on it lives in the separate `pgmq_workflow` repo. It is a **pure library** — no OTP `mod:`, no repo of its own; it talks to a repo supplied by the host. The repo is a runtime atom, so pgqueue has **no compile dependency** on its host. Depends only on `:ecto_sql` + `:jason`.

## Adopting PgQueue in a Host App

1. Add `{:pgqueue, in_umbrella: true}` to the host app's `deps`.
2. Configure it against the host's repo — via app env, NOT repo `start_link` opts (see the `PgQueue.Notifier` gotcha below):

       config :pgqueue, PgQueue,
         repo: MyApp.Repo,
         queues: [default: 10, mailers: 5, webhooks: [concurrency: 5, fifo: true]],
         notify: true,
         poll_interval: :timer.seconds(1),
         job_timeout: 300,
         prune_max_age: 60 * 60 * 24 * 7,
         prune_interval: :timer.hours(1)

   A queue is `name: concurrency`, or `name: [concurrency: n, fifo: true]` for strict-FIFO claiming — dedicate fifo queues to `PgQueue.Chain` workloads (bare workers on a fifo queue share pgmq's default group and so serialize). Other keys: `notify_throttle_ms` (insert-trigger throttle, default 250), `extensions` (`PgQueue.Extension` modules, e.g. `PgWorkflow.Extension` from pgmq_workflow), `testing` (`:inline` / `:manual`).
3. Add `PgQueue.child_specs/0` to the host's supervision tree **after its repo**.
4. Install pgmq and provision queues in a migration: `PgQueue.Migration.up(queues: [...])` / `down(queues: [...])`. Listing queues there is optional — configured queues are otherwise created at boot by `PgQueue.Initializer`.

## Module Responsibilities

- **PgQueue** — engine: `insert/1` (inline / manual / enqueue), `run_job` + `apply_result` (archive / retry-with-backoff / discard; `execute_claimed/2` = both in the claiming task, with a rescued ack so a DB blip at archive time degrades to vt redelivery instead of a crash), `drain_queue/2`, `child_specs/0` (task supervisor + per-queue producers + pruner; `[]` producers under inline testing)
- **PgQueue.Pgmq** — thin client over the extension's `pgmq.*` functions (`create` / `send` / `send_batch` / `read` / `delete` / `archive` / `set_vt` / `purge_queue` / `metrics`); the extension owns claiming (`FOR UPDATE SKIP LOCKED`), the visibility timeout and `read_ct`. `archive/4` calls `pgmq.archive` then stamps the Oban-style terminal `status` + `meta` onto the archived message (pgmq's archive has no such columns); `snooze/3` = `pgmq.set_vt` + a `read_ct` rollback (pgmq has no snooze). Queues are created lazily on first `send`
- **PgQueue.Worker / PgQueue.Job** — `Oban.Worker`-style behaviour (`use PgQueue.Worker, queue:, max_attempts:, meta:, schedule_in:, backoff:, timeout:` + `new/1,2`) and job struct; `perform/1` returns `:ok | {:cancel, r} | {:discard, r} | {:error, r} | {:snooze, s}`. Overridable `backoff/1` (default exponential `initial 5 × factor 2`, max 300, jitter — `backoff_seconds/2`) and `timeout/1` (ms, default `:infinity`; `run_job/1` then runs the attempt in a linked task carrying the testing mode and kills it, `{:error, {:timeout, ms}}`). Optional `on_discard/2` runs when the queue gives up on a job (last attempt error/crash/timeout/killed task — not a self-discard), BEFORE the archive, so a raise leaves the message claimed for redelivery
- **PgQueue.Chain / PgQueue.Snooze** — Chain = strict per-partition FIFO (`chain: [by: [args: :key]]`, `:hold` policies): jobs are stamped with pgmq's `x-pgmq-group` header per partition, and on a `fifo: true` queue the producer claims via `pgmq.read_grouped_head` (one in-flight message per group — pgmq's FIFO-queues machinery); the execution gate stays as the policy layer + ordering backstop on plain queues (gate reads the queue TABLE, so retry backoffs/vt-expiry can't reorder). Workers implement `process/1`. `Snooze.until_ready/2` (snooze until the earliest blocker could change state) is public for extensions that gate jobs too
- **PgQueue.Extension** — hooks for libraries built on the queue, configured as `extensions: [Mod]`: `child_specs/1` (started by `child_specs/0` after `PgQueue.Registry`, before producers/notifier; skipped in inline/manual testing), `notify_channels/0` + `handle_notification/2` (the Notifier LISTENs and dispatches, rescued), `prune/1` (run by the Pruner, rescued). The WORKFLOW ENGINE is not here: it lives in the separate `pgmq_workflow` repo (`PgWorkflow`, its own `pgmq_workflow` schema) and plugs in through these hooks plus the worker callback `on_discard/2`
- **PgQueue.Notifier** — opt-in LISTEN/NOTIFY (`config :pgqueue, PgQueue, notify: true`): listens on pgmq's per-queue insert-trigger channel (`Pgmq.enable_notify/2`, throttled) plus explicit wake notifies, and nudges the matching `PgQueue.Producer` (registered in `PgQueue.Registry`) — jobs and workflow wakes start in ms instead of a poll tick; polling stays as fallback. GOTCHA: it derives its LISTEN connection from `repo.config()` — config the repo via app env (start_link opts are invisible to `config/0`)
- **PgQueue.Producer** — per-queue poller (interval polling + top-up dispatch on job completion), one monitored task per job under `PgQueue.TaskSupervisor`. The task runs AND acks its own outcome (`PgQueue.execute_claimed/2`), so a job finishing during a producer restart is still archived; the producer's completion report is capacity bookkeeping only, and its `:DOWN` fallback applies `{:error, {:down, _}}` for tasks killed before acking (safe to double-apply — acks are idempotent, archive stamps first-write-wins); **PgQueue.Pruner** trims the archive
- **PgQueue.Migration** — `up(queues:)` installs pgmq by running the vendored `priv/sql/pgmq.sql` then `pgmq.create/1` per queue; `down(queues:)` drops the queues (leaves pgmq installed). pgmq is **vendored as a pure-SQL install** (100% pl/pgSQL — no compiled extension) that runs on **stock Postgres** (the `pgvector/pgvector` image) with **no `CREATE EXTENSION`**; `install_pgmq/1` applies it atomically and idempotently, splitting the multi-statement script itself (Ecto's Postgres adapter takes one statement per query — `query_many` is MySQL-only). `install_pgmq/1` also runs standalone — release `eval`, IEx, or `mix pgqueue.install` — for prod installs outside a migration. pgmq keeps its per-queue tables `pgmq.q_<name>` / `pgmq.a_<name>` in its own `pgmq` schema
- **PgQueue.Testing** — `with_testing_mode/2`, `assert_enqueued/1` / `refute_enqueued/1` (queue defaults to `:default`), `all_enqueued/1`

## Job Semantics & Testing

- Retries mirror Oban `max_attempts` (pgmq's `read_ct` + backoff, then archived as `discarded`); `{:cancel, reason}` archives as `cancelled`; `{:snooze, s}` reschedules without consuming an attempt.
- Poison messages never crash a claimer: a worker name with no live atom (renamed/removed worker, or only a newer node has it mid-rolling-deploy) decodes with the string kept as `job.worker` and fails `{:error, {:unknown_worker, name}}` through the normal retry/discard path, while a message that cannot decode at all is archived `discarded` at claim time (`PgQueue.safe_decode/2` + `discard_undecodable/3`); after discarding, dispatch nudges itself with the notifier's `:notify` message so a poison batch cannot idle free capacity until the next poll.
- Tests: pgqueue's own suite (`test/pg_queue/`, via `PgQueue.TestRepo` + `PgQueue.QueueCase` — `config/test.exs` points the standalone suite at a local `pgqueue_test` database); `PgQueue.drain_queue/2` runs jobs synchronously (`with_scheduled: true` also wakes gated/scheduled ones).

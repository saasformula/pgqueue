# PgQueue

A reusable, dependency-light background-job and workflow engine backed by
[pgmq](https://github.com/pgmq/pgmq) — Oban-style ergonomics, self-contained
implementation.

Reach for it when an umbrella app needs durable background jobs but you don't
want to pull in Oban. `PgQueue` is a **pure library**: it has no OTP
`mod:`, no repo of its own, and **no compile dependency on the host** (the
repo is a runtime atom). The host supplies its own Ecto repo and adds
`PgQueue.child_specs/0` to its supervision tree. It depends only on
`:ecto_sql`, `:postgrex`, and `:jason`, and runs on **stock PostgreSQL** —
pgmq is vendored as a pure-SQL install (100% pl/pgSQL, no `CREATE EXTENSION`).

First adopter: [`apps/helpdesk`](../helpdesk/README.md), which replaced its
Oban instance with `PgQueue`.

## Features

- At-least-once delivery with per-queue concurrency limits.
- Retries with exponential backoff (Oban-style `max_attempts`, a per-worker
  `backoff:` shape or `backoff/1`), per-attempt `timeout:`, plus
  `{:cancel, _}`, `{:discard, _}`, and attempt-neutral `{:snooze, _}`.
- Poison-message safety: a job whose worker module no longer exists fails
  through the normal retry/discard path (a newer node can still claim it
  mid-rolling-deploy), and an undecodable message is archived `discarded` at
  claim time — neither can crash a producer.
- **Workflows** — dependency-DAG jobs (fan-out / fan-in, multi-queue,
  recorded outputs, cascade policies) via `PgQueue.Workflow`, with a
  LangGraph-style shared state document, per-key reducers, conditional
  routing, dynamic fan-out, cycles, human-in-the-loop interrupts, time
  travel and streaming.
- **Chains** — strict per-partition FIFO ordering via `PgQueue.Chain`.
- Opt-in **LISTEN/NOTIFY** wakes so jobs and workflow steps start in
  milliseconds instead of on the next poll tick; polling remains the
  self-healing fallback.
- Inline / manual **test modes** with `assert_enqueued` helpers.

## Adopting PgQueue in a host app

1. Add the dependency:

   ```elixir
   {:pgqueue, in_umbrella: true}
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
   workloads. Other keys: `notify_throttle_ms` (default 250),
   `workflow_rescue_interval` (rescue-poll cadence for dependency-gated jobs,
   default 300s), `testing` (`:inline` / `:manual`).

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
   outside a migration, `PgQueue.install/…` also runs from a release `eval`,
   IEx, or `mix pgqueue.install`.

## Defining and enqueuing a worker

```elixir
defmodule MyApp.WelcomeEmail do
  use PgQueue.Worker, queue: :mailers, max_attempts: 5

  @impl true
  def perform(%PgQueue.Job{args: %{"user_id" => id}}) do
    # :ok | {:cancel, reason} | {:discard, reason} | {:error, reason} | {:snooze, seconds}
    MyApp.Mailer.welcome(id)
  end
end

# enqueue
%{user_id: user.id} |> MyApp.WelcomeEmail.new() |> PgQueue.insert()
```

`insert/1` honors the configured test mode (inline / manual / real enqueue).

## Workflows and chains

- **`PgQueue.Workflow`** — named-job dependency DAGs: `new`, `add`,
  `add_workflow`, `insert`; fan-out / fan-in across queues; recorded outputs
  (`get_recorded` / `all_recorded`); cascade policies (`on_cancelled:` /
  `on_discarded:`); ops (`status`, `cancel_all`, `retry_failed`); a
  `:unique_key` enforced by a unique index. Graph state lives in dedicated
  `pgqueue.workflows` / `pgqueue.workflow_jobs` tables (installed by
  `PgQueue.Migration`), not in messages — so gate checks are PK lookups and
  archive pruning can't break a running workflow. Execution is event-driven:
  a settling job decrements its dependents' `remaining_deps` in the same
  transaction and wakes any that hit zero; polling is only the backstop.
  - **Shared state** (LangGraph's `StateGraph` state): `new(state:, reducers:)`
    seeds a JSON document with per-key reducers (`:replace`, `:append`,
    `:merge`, `:sum`, or a named `&Mod.fun/2`). A job writes by returning
    `{:ok, value, update: %{...}}` — applied atomically with its completion,
    so a failed attempt writes nothing — and reads with `get_state/1`;
    `update_state/2` writes from outside, `overwrite/1` bypasses a reducer.
  - **Routing** (LangGraph's conditional edges): a job picks which dependents
    proceed with `{:ok, value, goto: :name}`, or a router declared on the
    graph (`add(..., route: &Mod.fun/2)`) decides from its value and the
    state. Dependents no path reaches settle `skipped`; joins run if any path
    reached them.
  - **Dynamic fan-out** (LangGraph's `Send`): `{:ok, value, send: jobs}` adds
    jobs to the running graph; the sender's dependents wait for all of them
    (map-reduce with a deferred fan-in).
  - **Cycles** (LangGraph's loops): routing back to the job itself or an
    ancestor re-runs it and everything downstream, the state carrying over —
    the agent ↔ tools loop — bounded by `new(recursion_limit: n)`.
  - **Human-in-the-loop** (LangGraph's `interrupt()`): `Workflow.interrupt/1`
    pauses a job until `Workflow.resume/3` answers it; static
    `interrupt_before:` / `interrupt_after:` breakpoints; the workflow reports
    `:interrupted` and `interrupts/1` lists what is waiting.
  - **Time travel** (LangGraph's checkpoints): every step is checkpointed —
    `history/2` lists them with their writes, settled jobs and state (an
    audit trail) — and `replay/3` resumes from an earlier step, or forks with
    a state `update:`.
  - **Streaming** (LangGraph's `stream()` / `invoke()`): an event per step
    plus custom events jobs `emit/2`; `events/2`, a live `stream/2`,
    `await/2`, and push `subscribe/1` over LISTEN/NOTIFY.
  - **Caching** (LangGraph's `CachePolicy`): `use PgQueue.Workflow, cache:
    [ttl: n]` reuses an earlier run's result for the same input.
  - **Error handlers** (LangGraph's node error handlers): a worker's
    `handle_error/2` turns a final failure into a handled completion that
    routes to compensation.
  - **Visualization** (LangGraph's `draw_mermaid()`): `to_mermaid/2` renders
    a built workflow, or an inserted one with live states, as a Mermaid
    flowchart.
- **`PgQueue.Chain`** — strict per-partition FIFO
  (`chain: [by: [args: :key]]`, with `:hold` policies). Jobs are stamped with
  pgmq's `x-pgmq-group` header per partition; on a `fifo: true` queue the
  producer claims one in-flight message per group.

## Module map

| Module | Responsibility |
| --- | --- |
| `PgQueue` | Engine: `insert/1`, job execution, retry/backoff, `drain_queue/2`, `child_specs/0`. |
| `PgQueue.Pgmq` | Thin client over pgmq's `pgmq.*` functions (send/read/delete/archive/set_vt/metrics); adds Oban-style terminal `status`/`meta` and a `snooze`. |
| `PgQueue.Worker` / `PgQueue.Job` | `Oban.Worker`-style behaviour + job struct. |
| `PgQueue.Workflow` / `PgQueue.Chain` / `PgQueue.Snooze` | Workflow DAGs, FIFO chains, snooze semantics. |
| `PgQueue.Producer` / `PgQueue.Pruner` | Per-queue poller + top-up dispatch; archive trimming. |
| `PgQueue.Notifier` | Opt-in LISTEN/NOTIFY wakes. |
| `PgQueue.Initializer` | Creates configured queues at boot. |
| `PgQueue.Migration` | Installs vendored pgmq + workflow tables; creates/drops queues. |
| `PgQueue.Testing` | `with_testing_mode/2`, `assert_enqueued/1`, `refute_enqueued/1`, `all_enqueued/1`. |
| `mix pgqueue.install` | Standalone pgmq install task. |

## Testing

The library ships its own suite against a test-only repo (it has no repo of
its own):

```sh
# from the umbrella root
mix test apps/pgqueue/test
```

In host apps, set `config :pgqueue, PgQueue, testing: :inline` to run jobs
synchronously at enqueue time, or use `PgQueue.Testing.assert_enqueued/1`
under `:manual`. `PgQueue.drain_queue/1` runs whole single-queue workflow
graphs to completion (wakes fire in-drain).

See [`CLAUDE.md`](CLAUDE.md) for the full configuration reference and internal
semantics.

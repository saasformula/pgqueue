# PgQueue Web

A LiveView dashboard for [PgQueue](../README.md), in the spirit of Oban Web.

- **Jobs** — every queue's jobs by state (available, scheduled, executing, retryable, completed, cancelled, discarded), with counts per state and per queue, a search box (`worker:Mailer`, `args.user_id:42`, `meta.tenant:acme`, `id:17`, `queue:default`, or any text), and bulk actions.
- **A job** — its args, meta, timestamps, the reason it was cancelled or discarded, and every failed, snoozed or crashed attempt `worker_logs` recorded.
- **Queues** — each queue's config (configured, discovered by a prefix entry, or unmanaged), its concurrency, fifo and claim timeout, the nodes running it, and its counts. Pause and resume appear when pgqueue has `PgQueue.pause_queue/1`.
- **Cron** — the crontab, with each entry's last enqueue and next run.
- **Actions** — run a scheduled or retryable job now, retry a finished one (a job that used every attempt gets one more, as `Oban.retry_job/2` does), cancel or delete jobs one at a time or in bulk. Each action only touches the job while it is still in the state the page showed.
- **Live** — pages reload every 1, 2, 5 or 15 seconds, or not at all; the browser remembers the choice.

It is a separate package so pgqueue itself stays free of Phoenix. It lives in this repository's `pgqueue_web` directory.

## Installing

```elixir
# mix.exs
{:pgqueue, "~> 0.1"},
{:pgqueue_web, git: "https://github.com/saasformula/pgqueue.git", sparse: "pgqueue_web"}
```

pgqueue_web is not on hex.pm: it comes from the pgqueue repository, and takes pgqueue from hex.pm as the host does. A host that takes pgqueue from git instead marks its own pgqueue dependency `override: true`. pgqueue_web reads some of pgqueue's internals, so keep the two at matching versions.

Mount the dashboard in the router, behind the host's own authentication:

```elixir
defmodule MyAppWeb.Router do
  use MyAppWeb, :router
  import PgQueue.Web.Router

  scope "/admin" do
    pipe_through [:browser, :require_admin]

    pgqueue_dashboard "/jobs"
  end
end
```

It needs what any LiveView does: a pipeline that fetches the session and protects from forgery, and the endpoint's `socket "/live", Phoenix.LiveView.Socket`. It brings its own root layout, CSS and JavaScript (the Phoenix and LiveView clients the host already has), so the host's assets play no part. It reads pgqueue's own config (`config :pgqueue, PgQueue`).

Options: `:as` (to mount it more than once), `:resolver`, `:on_mount`, `:socket_path` (default `"/live"`) and `:transport` (`"websocket"` or `"longpoll"`). See `PgQueue.Web.Router`.

## Who may do what

Anyone who reaches the route sees every job's args, so keep it behind authentication. A resolver decides between acting and only looking:

```elixir
defmodule MyAppWeb.PgQueueResolver do
  use PgQueue.Web.Resolver

  @impl true
  def resolve_user(conn), do: conn.assigns[:current_user]

  @impl true
  def resolve_access(%{role: :admin}), do: :all
  def resolve_access(%{}), do: :read_only
  def resolve_access(nil), do: {:forbidden, "/login"}
end

pgqueue_dashboard "/jobs", resolver: MyAppWeb.PgQueueResolver
```

The resolved user travels to the LiveView in its signed (not encrypted) session: return what access needs, not a whole record.

## How states are read

pgqueue has no jobs table: a job is a pgmq message, in its queue's table while it waits or runs, in the archive once it finishes. A job that completed under `ack: :delete` or `ack: :ignore` leaves nothing to show; a cancelled or discarded one is archived whatever its ack.

A message that is claimed and not yet visible is either running or waiting out a retry backoff; pgmq cannot tell them apart. The dashboard asks `worker_logs`: a failure recorded since the latest claim makes it **retryable**, a snooze **scheduled**, nothing **executing**. With `db_worker_logs: false`, every such job shows as executing. So does a job whose node died mid-run, until its claim's visibility timeout (`job_timeout`) passes and it shows as available again.

## Cost

Each refresh counts every queue's jobs: one statement over each queue's table and archive, plus an index probe into `worker_logs` per claimed message. It runs in a transaction of its own with JIT compilation off (the planner would otherwise JIT-compile the `worker_logs` probes, which takes far longer than running them) and a 15 second statement timeout. With very large archives or hundreds of queues, choose a slower refresh, or prune the archive sooner (`prune_max_age`).

## Developing

```sh
mix test   # creates pgqueue_web_test on a local Postgres (PGHOST, PGUSER, PGPASSWORD)
mix dev    # http://localhost:4010: a seeded dashboard with workers that succeed, fail, snooze and run long
```

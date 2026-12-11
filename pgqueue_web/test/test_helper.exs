# pgqueue has no repo of its own: point it at the suite's. `:manual` testing
# only inserts jobs, so tests put them in any state themselves, and starts
# no producers.
Application.put_env(:pgqueue, PgQueue,
  repo: PgQueue.Web.TestRepo,
  testing: :manual,
  queues: [
    web_default: 4,
    web_fifo: [concurrency: 1, fifo: true],
    flows: [prefix: "wf_", concurrency: 2]
  ],
  crontab: [
    {"*/5 * * * *", PgQueue.Web.TestWorker},
    {"0 3 * * *", PgQueue.Web.TestWorker, args: %{"report" => "daily"}, queue: :web_fifo}
  ]
)

{:ok, _} = PgQueue.Web.TestRepo.start_link()

# One-time DDL on the plain pool, before the sandbox takes over (idempotent).
PgQueue.Migration.install_pgmq(PgQueue.Web.TestRepo)
PgQueue.WorkerLog.install(PgQueue.Web.TestRepo)

Ecto.Adapters.SQL.Sandbox.mode(PgQueue.Web.TestRepo, :manual)

{:ok, _} = PgQueue.Web.TestEndpoint.start_link()

ExUnit.start(capture_log: true)

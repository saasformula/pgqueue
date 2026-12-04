# pgqueue has no repo of its own: point it at the suite's PgQueue.TestRepo,
# with inline testing as the default.
Application.put_env(:pgqueue, PgQueue, repo: PgQueue.TestRepo, testing: :inline)

{:ok, _} = PgQueue.TestRepo.start_link()

# One-time DDL on the plain (auto-mode) pool, before the sandbox takes over:
# an idempotent no-op when pgmq is already present.
PgQueue.Migration.install_pgmq(PgQueue.TestRepo)
PgQueue.WorkerLog.install(PgQueue.TestRepo)

Ecto.Adapters.SQL.Sandbox.mode(PgQueue.TestRepo, :manual)

ExUnit.start()

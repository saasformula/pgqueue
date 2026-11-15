# pgqueue's own suite runs against PgQueue.TestRepo, not a host app's repo:
# point the library at it (replacing any host repo the umbrella config names)
# while keeping the inline testing default.
Application.put_env(:pgqueue, PgQueue, repo: PgQueue.TestRepo, testing: :inline)

{:ok, _} = PgQueue.TestRepo.start_link()

# One-time DDL on the plain (auto-mode) pool, before the sandbox takes over:
# an idempotent no-op when pgmq is already present.
PgQueue.Migration.install_pgmq(PgQueue.TestRepo)

Ecto.Adapters.SQL.Sandbox.mode(PgQueue.TestRepo, :manual)

ExUnit.start()

import Config

# The suite's own repo (test/support/test_repo.ex), pointed at a disposable
# local database that the `mix test` alias creates (`ecto.create`).
# test/test_helper.exs installs pgmq and the workflow tables on it.
config :pgqueue, PgQueue.TestRepo,
  username: System.get_env("PGUSER", "postgres"),
  password: System.get_env("PGPASSWORD", "postgres"),
  hostname: System.get_env("PGHOST", "localhost"),
  database: "pgqueue_test#{System.get_env("MIX_TEST_PARTITION")}",
  pool: Ecto.Adapters.SQL.Sandbox,
  pool_size: 10

# The engine narrates claims and retries at info; keep test output readable.
config :logger, level: :warning

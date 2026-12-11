import Config

# The suite's own repo (test/support/test_repo.ex), pointed at a disposable
# local database that the `mix test` alias creates.
config :pgqueue_web, PgQueue.Web.TestRepo,
  username: System.get_env("PGUSER", "postgres"),
  password: System.get_env("PGPASSWORD", "postgres"),
  hostname: System.get_env("PGHOST", "localhost"),
  database: "pgqueue_web_test#{System.get_env("MIX_TEST_PARTITION")}",
  pool: Ecto.Adapters.SQL.Sandbox,
  pool_size: 10

config :pgqueue_web, PgQueue.Web.TestEndpoint,
  url: [host: "localhost"],
  secret_key_base: String.duplicate("pgqueue_web_test_secret_", 4),
  live_view: [signing_salt: "pgqueue_web_test"],
  server: false

config :logger, level: :warning

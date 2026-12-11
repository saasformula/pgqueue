import Config

# The dev server's database: dev.exs creates it, installs pgmq and seeds it.
config :pgqueue_web, PgQueue.Web.DevRepo,
  username: System.get_env("PGUSER", "postgres"),
  password: System.get_env("PGPASSWORD", "postgres"),
  hostname: System.get_env("PGHOST", "localhost"),
  database: "pgqueue_web_dev",
  pool_size: 10

config :logger, level: :info

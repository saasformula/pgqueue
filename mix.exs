defmodule PgQueue.MixProject do
  use Mix.Project

  def project do
    [
      app: :pgqueue,
      version: "0.1.0",
      elixir: "~> 1.20",
      elixirc_paths: elixirc_paths(Mix.env()),
      elixirc_options: [warnings_as_errors: true],
      start_permanent: Mix.env() == :prod,
      aliases: aliases(),
      deps: deps()
    ]
  end

  def cli do
    [preferred_envs: [test: :test]]
  end

  # Library only — no `mod:`. The host app (which owns the Ecto repo) starts the
  # queue via `PgQueue.child_specs/0`, so the producers boot after the repo.
  def application do
    [extra_applications: [:logger]]
  end

  defp elixirc_paths(:test), do: ["lib", "test/support"]
  defp elixirc_paths(_), do: ["lib"]

  defp aliases do
    [
      # The suite's own repo (see test/support/test_repo.ex); the database is
      # shared with the other apps' test repos, so create is usually a no-op.
      test: ["ecto.create --quiet -r PgQueue.TestRepo", "test"]
    ]
  end

  defp deps do
    [
      {:ecto_sql, "~> 3.14"},
      # Postgres-only by nature (pgmq): postgrex is optional for ecto_sql but
      # required here — `PgQueue.Pgmq` matches `%Postgrex.Error{}` directly.
      {:postgrex, "~> 0.22"},
      {:jason, "~> 1.4"}
    ]
  end
end

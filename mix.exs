defmodule PgQueue.MixProject do
  use Mix.Project

  @version "0.3.0"
  @source_url "https://github.com/saasformula/pgqueue"

  def project do
    [
      app: :pgqueue,
      version: @version,
      elixir: "~> 1.18",
      elixirc_paths: elixirc_paths(Mix.env()),
      # Strict only in this repo: a host compiles pgqueue as a dependency in
      # :prod, where a warning a newer Elixir adds must not fail its build.
      elixirc_options: [warnings_as_errors: Mix.env() in [:dev, :test]],
      start_permanent: Mix.env() == :prod,
      aliases: aliases(),
      deps: deps(),
      description: description(),
      package: package(),
      name: "PgQueue",
      source_url: @source_url,
      homepage_url: @source_url,
      docs: docs()
    ]
  end

  def cli do
    [preferred_envs: [test: :test]]
  end

  # Library only — no `mod:`. The host app (which owns the Ecto repo) starts the
  # queue via `PgQueue.child_specs/0`, so the producers boot after the repo.
  def application do
    [extra_applications: [:logger, :crypto]]
  end

  defp elixirc_paths(:test), do: ["lib", "test/support"]
  defp elixirc_paths(_), do: ["lib"]

  defp aliases do
    [
      # The suite's own repo (see test/support/test_repo.ex): create its database
      # if it is not there yet.
      test: ["ecto.create --quiet -r PgQueue.TestRepo", "test"]
    ]
  end

  defp deps do
    [
      {:ecto_sql, "~> 3.14"},
      # Postgres-only by nature (pgmq): postgrex is optional for ecto_sql but
      # required here — `PgQueue.Pgmq` matches `%Postgrex.Error{}` directly.
      {:postgrex, "~> 0.22"},
      {:jason, "~> 1.4"},
      {:telemetry, "~> 1.0"},
      {:ex_doc, "~> 0.40", only: :dev, runtime: false}
    ]
  end

  defp description do
    "Background jobs for Elixir backed by pgmq on PostgreSQL: Oban-style " <>
      "workers, retries, FIFO chains, cron and LISTEN/NOTIFY wake-ups."
  end

  # `priv/` carries the vendored pgmq install SQL and its license.
  defp package do
    [
      licenses: ["Apache-2.0"],
      links: %{
        "GitHub" => @source_url,
        "Changelog" => "#{@source_url}/blob/main/CHANGELOG.md",
        "pgmq" => "https://github.com/pgmq/pgmq"
      },
      files: ~w(lib priv .formatter.exs mix.exs README.md CHANGELOG.md LICENSE)
    ]
  end

  defp docs do
    [
      main: "readme",
      source_ref: "v#{@version}",
      extras: ["README.md", "DESIGN.md", "CHANGELOG.md", "LICENSE"],
      # DESIGN.md names these internal (@moduledoc false) modules: show them
      # as code without linking to a page that doesn't exist.
      skip_code_autolink_to: [
        "PgQueue.Heartbeat",
        "PgQueue.LocalQueues",
        "PgQueue.Pause",
        "PgQueue.QueueManager",
        "PgQueue.Queues"
      ],
      groups_for_modules: [
        Jobs: [PgQueue, PgQueue.Worker, PgQueue.Job, PgQueue.Chain, PgQueue.Snooze],
        Scheduling: [PgQueue.Cron, PgQueue.Cron.Expression],
        "Queues and runtime": [
          PgQueue.Discovery,
          PgQueue.Producer,
          PgQueue.Notifier,
          PgQueue.Pruner,
          PgQueue.Initializer
        ],
        Database: [PgQueue.Pgmq, PgQueue.Migration, PgQueue.WorkerLog],
        "Configuration and extension": [PgQueue.Config, PgQueue.Extension],
        Testing: [PgQueue.Testing]
      ]
    ]
  end
end

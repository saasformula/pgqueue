defmodule PgQueue.Web.MixProject do
  use Mix.Project

  def project do
    [
      app: :pgqueue_web,
      version: "0.1.0",
      elixir: "~> 1.18",
      elixirc_paths: elixirc_paths(Mix.env()),
      # Strict only in this repo, as pgqueue is: a host compiles it in :prod.
      elixirc_options: [warnings_as_errors: Mix.env() in [:dev, :test]],
      start_permanent: Mix.env() == :prod,
      aliases: aliases(),
      deps: deps()
    ]
  end

  def cli do
    [preferred_envs: [test: :test]]
  end

  # A library like pgqueue itself: no `mod:`. The host mounts the dashboard in
  # its router (`PgQueue.Web.Router.pgqueue_dashboard/2`), behind its own
  # endpoint, session and authentication.
  def application do
    [extra_applications: [:logger]]
  end

  defp elixirc_paths(:test), do: ["lib", "test/support"]
  defp elixirc_paths(_), do: ["lib"]

  defp aliases do
    [
      test: ["ecto.create --quiet -r PgQueue.Web.TestRepo", "test"],
      # A standalone dashboard over a local database, seeded with jobs in
      # every state (see dev.exs).
      dev: "run --no-halt dev.exs"
    ]
  end

  defp deps do
    [
      pgqueue_dep(),
      {:phoenix_live_view, "~> 1.1"},
      {:phoenix_html, "~> 4.1"},
      {:jason, "~> 1.4"},
      {:lazy_html, ">= 0.1.0", only: :test},
      {:bandit, "~> 1.5", only: :dev}
    ]
  end

  # Inside the pgqueue repository (this package's own suite and dev server)
  # it builds against the pgqueue next to it. As a host's git dependency
  # (`sparse: "pgqueue_web"`) only this directory is checked out, so it takes
  # pgqueue from hex.pm, as the host does; a host that takes pgqueue from git
  # instead marks its own pgqueue dependency `override: true`.
  defp pgqueue_dep do
    if File.exists?(Path.expand("../lib/pg_queue.ex", __DIR__)) do
      {:pgqueue, path: ".."}
    else
      {:pgqueue, "~> 0.1"}
    end
  end
end

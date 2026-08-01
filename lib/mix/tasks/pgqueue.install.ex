defmodule Mix.Tasks.Pgqueue.Install do
  @shortdoc "Installs the vendored pgmq SQL into the configured repo's database"

  @moduledoc """
  Runs `priv/sql/pgmq.sql` against the repo configured in
  `config :pgqueue, PgQueue, repo:`, installing pgmq on stock Postgres **without**
  `CREATE EXTENSION`. Safe to re-run: it is a no-op when pgmq is already
  installed.

      mix pgqueue.install

  Normally the host app's migration installs pgmq (via `PgQueue.Migration.up/1`);
  this task is for installing/upgrading it standalone — e.g. a dev/staging box or
  a DBA-run step. In a release (no Mix), use
  `bin/my_app eval "PgQueue.Migration.install_pgmq(MyApp.Repo)"` instead.
  """

  use Mix.Task

  @requirements ["app.config"]

  @impl Mix.Task
  def run(_args) do
    repo =
      :pgqueue
      |> Application.fetch_env!(PgQueue)
      |> Keyword.fetch!(:repo)

    {:ok, _} = Application.ensure_all_started(:ecto_sql)
    {:ok, _} = repo.start_link(pool_size: 2)

    PgQueue.Migration.install_pgmq(repo)
    Mix.shell().info("pgmq installed into #{inspect(repo)}'s database.")
  end
end

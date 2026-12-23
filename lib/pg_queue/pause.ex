defmodule PgQueue.Pause do
  @moduledoc false
  # Paused queues, behind `PgQueue.pause_queue/1`, `resume_queue/1`,
  # `pause_all_queues/0`, `resume_all_queues/0`, `queue_paused?/1` and
  # `paused_queues/0`.
  #
  # A paused queue is a row in `paused_queues`. Producers claim with
  # `unless_paused: true` (`PgQueue.Pgmq.read/4`), which reads that row in the
  # claiming statement itself and asks pgmq for no message while it exists. So
  # a pause needs no message to reach the producers: it holds on every
  # instance, on instances started later, and across restarts, from each
  # producer's next claim until the row is deleted.

  require Logger

  import PgQueue.Config, only: [repo: 0]

  alias PgQueue.Pgmq

  @table "paused_queues"

  @doc false
  @spec table() :: String.t()
  def table, do: @table

  @doc false
  # The DDL `PgQueue.Migration.install_pgmq/1` runs (idempotent).
  @spec create_sql() :: String.t()
  def create_sql do
    "CREATE TABLE IF NOT EXISTS #{@table} " <>
      "(name text PRIMARY KEY, paused_at timestamptz NOT NULL DEFAULT now())"
  end

  @doc false
  # Creates the table when it is missing, for `PgQueue.Initializer` and
  # `PgQueue.Discovery`: a host that upgraded without re-running
  # `install_pgmq/1` would otherwise have every producer's claim fail on it.
  # It looks first and creates only what is missing, so a role without CREATE
  # on the schema boots once a migration made the table.
  @spec ensure_table(module()) :: :ok
  def ensure_table(repo) do
    %{rows: [[exists?]]} = repo.query!("SELECT to_regclass($1::text) IS NOT NULL", [@table])
    unless exists?, do: create_table(repo)
    :ok
  end

  # Under the lock `install_pgmq/1` takes too, so nodes booting together, or
  # during a migration, wait for each other instead of failing on the create.
  defp create_table(repo) do
    {:ok, _} =
      repo.transact(
        fn ->
          PgQueue.Migration.lock_ddl(repo)
          {:ok, repo.query!(create_sql())}
        end,
        timeout: 300_000
      )
  end

  @spec pause(Pgmq.queue()) :: :ok | {:error, :unknown_queue}
  def pause(queue) do
    name = to_string(queue)

    if Pgmq.valid_name?(name) and Pgmq.exists?(name) do
      repo().query!(
        "INSERT INTO #{@table} (name) VALUES ($1) ON CONFLICT (name) DO NOTHING",
        [name]
      )

      Logger.info("PgQueue: paused queue #{name}")
      :ok
    else
      {:error, :unknown_queue}
    end
  end

  # Deleting the row is enough for the producers, which see it at their next
  # poll. The pg_notify on the queue's insert channel, sent when the delete
  # commits, wakes them now on every instance with `notify: true`, and the
  # local producer is woken directly for an instance without it.
  @spec resume(Pgmq.queue()) :: :ok
  def resume(queue) do
    name = to_string(queue)

    %{num_rows: resumed} =
      repo().query!(
        "WITH resumed AS (DELETE FROM #{@table} WHERE name = $1 RETURNING name) " <>
          "SELECT pg_notify($2, '') FROM resumed",
        [name, Pgmq.notify_channel(name)]
      )

    if resumed > 0 do
      Logger.info("PgQueue: resumed queue #{name}")
      wake(name)
    end

    :ok
  end

  # A row per queue rather than one for "all", so that one of them can be
  # resumed alone. Names pgqueue can't run (`PgQueue.Pgmq.valid_name?/1`) are
  # left out, as in `pause/1`.
  @spec pause_all() :: :ok
  def pause_all do
    %{num_rows: paused} =
      repo().query!(
        "INSERT INTO #{@table} (name) SELECT queue_name FROM pgmq.list_queues() " <>
          "WHERE queue_name ~ '^[a-z][a-z0-9_]{0,46}$' ON CONFLICT (name) DO NOTHING"
      )

    Logger.info("PgQueue: paused all queues (#{paused} were not paused yet)")
    :ok
  end

  # As `resume/1`, for every row. The channel is `Pgmq.notify_channel/1`'s.
  @spec resume_all() :: :ok
  def resume_all do
    %{rows: rows} =
      repo().query!(
        "WITH resumed AS (DELETE FROM #{@table} RETURNING name) " <>
          "SELECT name, pg_notify('pgmq.q_' || name || '.INSERT', '') FROM resumed"
      )

    Logger.info("PgQueue: resumed all queues (#{length(rows)} were paused)")
    Enum.each(rows, fn [name, _notified] -> wake(name) end)
  end

  @spec paused?(Pgmq.queue()) :: boolean()
  def paused?(queue) do
    %{rows: [[paused?]]} =
      repo().query!("SELECT EXISTS (SELECT 1 FROM #{@table} WHERE name = $1)", [to_string(queue)])

    paused?
  end

  @spec list() :: [String.t()]
  def list do
    repo().query!("SELECT name FROM #{@table} ORDER BY name").rows
    |> Enum.map(fn [name] -> name end)
  end

  # A configured queue's producer is registered under its atom, a runtime
  # queue's under its name.
  defp wake(name) do
    for key <- [name | existing_atom(name)],
        {pid, _value} <- Registry.lookup(PgQueue.Registry, {:producer, key}),
        do: send(pid, :notify)
  rescue
    # No registry: no producer runs on this instance.
    ArgumentError -> :ok
  end

  defp existing_atom(name) do
    [String.to_existing_atom(name)]
  rescue
    ArgumentError -> []
  end
end

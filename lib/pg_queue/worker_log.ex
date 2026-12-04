defmodule PgQueue.WorkerLog do
  @moduledoc """
  The `worker_logs` table: one row each time a worker's `perform/1` returns
  anything but `:ok` / `{:ok, _}`, or raises (exit and throw included).

  On by default; `config :pgqueue, PgQueue, db_worker_logs: false` turns it
  off. The host creates the table from one of its own migrations with
  `PgQueue.Migration.up_worker_logs/0` (see `PgQueue.Migration`).

  A row holds the job's message id, worker, queue, attempt, the result kind
  (`error`, `cancel`, `discard`, `snooze`, `exception`, `unexpected`), an
  error kind and the args' `tenant_code` when present. It NEVER holds an error
  message or the args: either can carry a person's contact details. The error
  kind is only a name — an exception's module, or the atom (or a tuple's
  leading atom) of a `{:error, reason}`-style return.

  The row is written after `perform/1` has returned, so any transaction the
  job opened is over and its rollback cannot take the row with it. It goes
  through the host's configured repo inside its own `repo.transaction/1` (a
  savepoint when a caller's transaction is open), and a failed write is
  logged, never raised: logging a failure must not fail the job.

  The table is partitioned by month on `inserted_at` (UTC), one partition
  `worker_logs_YYYY_MM` per month. `maintain/2` creates this month's and next
  month's partitions and, from day `:worker_logs_drop_day` (default 14) of a
  month on, drops every partition older than the current month — so a
  month's rows live until the 14th of the month after. `PgQueue.Pruner` runs
  it on every prune tick; repeated runs are no-ops.
  """

  require Logger

  alias PgQueue.Config
  alias PgQueue.Job

  @table "worker_logs"

  @doc "The table's name."
  @spec table() :: String.t()
  def table, do: @table

  @doc "Whether failed runs are logged (`:db_worker_logs`, default `true`)."
  @spec enabled?() :: boolean()
  def enabled?, do: Config.fetch!(:db_worker_logs) != false

  @doc """
  Records a non-ok `perform/1` result for `job`. `result` is the worker's raw
  return value, or `{:exception, kind, reason}` for a raise / exit / throw.
  A no-op for `:ok` / `{:ok, _}` and when logging is off.
  """
  @spec record(Job.t(), term()) :: :ok
  def record(%Job{} = job, result) do
    case classify(result) do
      :ok ->
        :ok

      {result_kind, error_kind} ->
        if enabled?(), do: insert(job, result_kind, error_kind), else: :ok
    end
  end

  @doc """
  The `{result_kind, error_kind}` a row would record for a worker result, or
  `:ok` for a successful one. Public for the telemetry metadata and tests.
  """
  @spec classify(term()) :: :ok | {String.t(), String.t() | nil}
  def classify(:ok), do: :ok
  def classify({:ok, _}), do: :ok
  def classify({:exception, :error, %module{}}), do: {"exception", inspect(module)}
  def classify({:exception, kind, _reason}), do: {"exception", Atom.to_string(kind)}
  def classify({:error, reason}), do: {"error", reason_kind(reason)}
  def classify({:cancel, reason}), do: {"cancel", reason_kind(reason)}
  def classify({:discard, reason}), do: {"discard", reason_kind(reason)}
  def classify(:discard), do: {"discard", nil}
  def classify({:snooze, _seconds}), do: {"snooze", nil}
  def classify(_other), do: {"unexpected", nil}

  # Only a name, never a message: an exception's module, an atom, or a
  # tuple's leading atom.
  defp reason_kind(%module{} = reason) when is_exception(reason), do: inspect(module)
  defp reason_kind(reason) when is_atom(reason) and not is_nil(reason), do: inspect_atom(reason)

  defp reason_kind(reason) when is_tuple(reason) and tuple_size(reason) > 0 do
    case elem(reason, 0) do
      tag when is_atom(tag) and not is_nil(tag) -> inspect_atom(tag)
      _ -> nil
    end
  end

  defp reason_kind(_reason), do: nil

  defp inspect_atom(atom) do
    case Atom.to_string(atom) do
      "Elixir." <> _ -> inspect(atom)
      name -> name
    end
  end

  defp insert(job, result_kind, error_kind) do
    repo = Config.repo()

    repo.transaction(fn ->
      repo.query!(
        "INSERT INTO #{@table} " <>
          "(msg_id, worker, queue, attempt, result_kind, error_kind, tenant_code, inserted_at) " <>
          "VALUES ($1, $2, $3, $4, $5, $6, $7, now())",
        [
          job.id,
          worker_name(job.worker),
          to_string(job.queue),
          job.attempt,
          result_kind,
          error_kind,
          tenant_code(job.args)
        ]
      )
    end)

    :ok
  rescue
    error ->
      Logger.warning("PgQueue: could not write a worker_logs row: " <> inspect(error.__struct__))
      :ok
  end

  defp worker_name(worker) when is_atom(worker), do: inspect(worker)
  defp worker_name(worker), do: to_string(worker)

  defp tenant_code(%{} = args) do
    case Map.get(args, "tenant_code", Map.get(args, :tenant_code)) do
      code when is_binary(code) -> code
      code when is_integer(code) -> Integer.to_string(code)
      code when is_atom(code) and not is_nil(code) -> Atom.to_string(code)
      _ -> nil
    end
  end

  defp tenant_code(_args), do: nil

  @doc """
  Creates the partitions for `today`'s month and the next one, and — when
  `today.day >= drop_day` — drops every partition of an earlier month.
  Returns the names of the partitions it dropped.
  """
  @spec maintain(Date.t(), pos_integer(), module()) :: [String.t()]
  def maintain(
        today \\ Date.utc_today(),
        drop_day \\ Config.fetch!(:worker_logs_drop_day),
        repo \\ Config.repo()
      ) do
    month = Date.beginning_of_month(today)
    next = Date.shift(month, month: 1)
    create_partition(repo, month)
    create_partition(repo, next)

    if today.day >= drop_day do
      current = partition_name(month)

      for name <- partitions(repo), name < current do
        repo.query!(~s(DROP TABLE IF EXISTS "#{name}"))
        name
      end
    else
      []
    end
  end

  @doc "The names of the table's partitions, oldest first."
  @spec partitions(module()) :: [String.t()]
  def partitions(repo \\ Config.repo()) do
    %{rows: rows} =
      repo.query!(
        "SELECT c.relname FROM pg_inherits i " <>
          "JOIN pg_class c ON c.oid = i.inhrelid " <>
          "JOIN pg_class p ON p.oid = i.inhparent " <>
          "WHERE p.relname = $1 AND p.relnamespace = to_regnamespace(current_schema()) " <>
          "ORDER BY c.relname",
        [@table]
      )

    Enum.map(rows, &hd/1)
  end

  defp create_partition(repo, %Date{} = month) do
    from = Date.beginning_of_month(month)
    to = Date.shift(from, month: 1)

    repo.query!(
      ~s(CREATE TABLE IF NOT EXISTS "#{partition_name(from)}" PARTITION OF #{@table} ) <>
        "FOR VALUES FROM ('#{from} 00:00:00+00') TO ('#{to} 00:00:00+00')"
    )
  end

  defp partition_name(%Date{year: y, month: m}),
    do: "#{@table}_#{y}_#{String.pad_leading(Integer.to_string(m), 2, "0")}"

  @doc false
  # The DDL of the partitioned parent table.
  @spec create_sql() :: [String.t()]
  def create_sql do
    [
      """
      CREATE TABLE IF NOT EXISTS #{@table} (
        id bigserial,
        msg_id bigint,
        worker text NOT NULL,
        queue text NOT NULL,
        attempt integer,
        result_kind text NOT NULL,
        error_kind text,
        tenant_code text,
        inserted_at timestamptz NOT NULL DEFAULT now(),
        PRIMARY KEY (id, inserted_at)
      ) PARTITION BY RANGE (inserted_at)
      """,
      "CREATE INDEX IF NOT EXISTS #{@table}_worker_index ON #{@table} (worker, inserted_at)"
    ]
  end

  @doc """
  Creates the partitioned table and the partitions for this month and the
  next in `repo`'s database if they are missing (idempotent).
  """
  @spec install(module()) :: :ok
  def install(repo) do
    Enum.each(create_sql(), &repo.query!/1)
    month = Date.beginning_of_month(Date.utc_today())
    create_partition(repo, month)
    create_partition(repo, Date.shift(month, month: 1))
    :ok
  end
end

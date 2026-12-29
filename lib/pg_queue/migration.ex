defmodule PgQueue.Migration do
  @moduledoc """
  Installs [pgmq](https://github.com/pgmq/pgmq) and provisions queues, in the
  spirit of `Oban.Migration`.

  pgmq is vendored as a **pure-SQL install** at `priv/sql/pgmq.sql`. The upstream
  extension is 100% pl/pgSQL — no compiled `.so` — and creates its own `pgmq`
  schema when it isn't running as an extension, so it installs on **stock
  Postgres** (e.g. the `pgvector/pgvector` image) *without* `CREATE EXTENSION
  pgmq`. `install_pgmq/1` runs that SQL atomically when pgmq is absent and is a
  no-op when it is already installed, so it is safe to call repeatedly (the
  script itself is not statement-idempotent — it contains bare `CREATE TYPE` /
  `CREATE FUNCTION`). To upgrade to a newer vendored pgmq, drop the `pgmq`
  schema and re-install.

  ## From a migration

      defmodule MyApp.Repo.Migrations.SetupPgmq do
        use Ecto.Migration

        def up, do: PgQueue.Migration.up(queues: [:default, :mailers])
        def down, do: PgQueue.Migration.down(queues: [:default, :mailers])
      end

  The vendored SQL is a multi-statement script and Ecto's Postgres adapter only
  accepts one statement per query (the extended protocol; `query_many` is
  MySQL-only), so `install_pgmq/1` splits the script into statements — honoring
  dollar-quoted function bodies, strings and comments — and runs them one by
  one. It runs on the migration's own connection, inside the migration
  transaction.

  ## On production / outside a migration

  `install_pgmq/1` takes a started repo, so the SQL can also be applied from a
  release without running migrations:

      bin/my_app eval "PgQueue.Migration.install_pgmq(MyApp.Repo)"

  from IEx (`PgQueue.Migration.install_pgmq(MyApp.Repo)`), via `mix
  pgqueue.install`, or — as a last resort — with psql directly:

      psql "$DATABASE_URL" -f priv/sql/pgmq.sql
  """

  @doc """
  Installs pgmq (idempotent) and creates the given queues, with the indexes
  unique jobs use (see `PgQueue.Unique`). Options:

    * `:queues` - queues to create up front (names, atoms or strings; see
      "Queue names" in `PgQueue` for the ones pgqueue can run). Optional;
      configured queues are otherwise provisioned at boot by
      `PgQueue.Initializer`.
  """
  def up(opts \\ []) do
    repo = Ecto.Migration.repo()
    install_pgmq(repo)

    Enum.each(queues(opts), fn queue ->
      repo.query!("SELECT pgmq.create($1)", [to_string(queue)], timeout: :infinity)

      if PgQueue.Pgmq.valid_name?(queue) do
        for sql <- PgQueue.Pgmq.unique_indexes_sql(queue),
            do: repo.query!(sql, [], timeout: :infinity)
      end
    end)
  end

  @doc """
  Builds the indexes unique jobs use (see `PgQueue.Unique`) on existing
  queues, when missing. `PgQueue.Pgmq.create/1` builds them too — at boot,
  for every configured queue — but holds the queue's writes, and the boot,
  while it reads the queue's archive. On a large archive, build them here
  first with `concurrently: true`, which does not, from a migration that runs
  outside a transaction:

      @disable_ddl_transaction true
      @disable_migration_lock true

      def up, do: PgQueue.Migration.up_unique_indexes(queues: [:default], concurrently: true)
      def down, do: :ok

  A queue that does not exist yet, as in a new database whose queues are created
  at boot, is skipped: it gets the indexes when it is created.

  A node that boots during a concurrent build leaves the queue to it, and its
  unique inserts there raise until the queue table's index is built.

  A concurrent build that fails leaves an invalid index of the same name
  behind, which this skips: drop it, then run again. Otherwise the next
  `PgQueue.Pgmq.create/1`, so the next boot, rebuilds it, holding the queue's
  writes meanwhile.
  """
  def up_unique_indexes(opts) do
    repo = Ecto.Migration.repo()
    concurrently = Keyword.get(opts, :concurrently, false)

    for queue <- queues(opts),
        exists?(repo, queue),
        sql <- PgQueue.Pgmq.unique_indexes_sql(queue, concurrently: concurrently),
        do: repo.query!(sql, [], timeout: :infinity)

    :ok
  end

  defp exists?(repo, queue) do
    table = "pgmq." <> PgQueue.Pgmq.queue_table(queue)
    %{rows: [[exists?]]} = repo.query!("SELECT to_regclass($1::text) IS NOT NULL", [table])
    exists?
  end

  @doc """
  Drops the given queues. Leaves pgmq itself installed, since other databases
  or apps in the same cluster may rely on it.
  """
  def down(opts \\ []) do
    repo = Ecto.Migration.repo()

    Enum.each(queues(opts), fn queue ->
      repo.query!("SELECT pgmq.drop_queue($1)", [to_string(queue)])
    end)
  end

  @doc """
  Creates the `worker_logs` table (see `PgQueue.WorkerLog`) from a host
  migration. Idempotent:

      def up, do: PgQueue.Migration.up_worker_logs()
      def down, do: PgQueue.Migration.down_worker_logs()

  The table is partitioned by month; `:years` (default this year and next)
  says which years' monthly partitions to create.
  """
  def up_worker_logs(opts \\ []) do
    repo = Ecto.Migration.repo()

    case Keyword.fetch(opts, :years) do
      {:ok, years} -> PgQueue.WorkerLog.install(repo, years)
      :error -> PgQueue.WorkerLog.install(repo)
    end
  end

  @doc "Drops the `worker_logs` table."
  def down_worker_logs do
    Ecto.Migration.repo().query!("DROP TABLE IF EXISTS #{PgQueue.WorkerLog.table()}")
    :ok
  end

  @doc """
  Installs the vendored pgmq SQL into `repo`'s database, in its own `pgmq`
  schema. Runs in a transaction: a no-op when pgmq is already installed, an
  all-or-nothing install when it is absent — so calling it repeatedly is safe.
  Also creates pgqueue's `cron_enqueuing` table (see `PgQueue.Cron`) and its
  `paused_queues` table (see `PgQueue.pause_queue/1`) when they are missing,
  so run it again (or a migration calling `up/1`) to upgrade.
  Usable from a migration, a release `eval`, IEx, or `mix pgqueue.install`.
  `repo` must already be started.
  """
  @spec install_pgmq(module()) :: :ok
  def install_pgmq(repo) do
    {:ok, _} =
      repo.transact(
        fn ->
          lock_ddl(repo)

          install =
            if pgmq_installed?(repo) do
              :already_installed
            else
              pgmq_sql()
              |> split_statements()
              |> Enum.each(&repo.query!(&1, [], timeout: 60_000))

              :installed
            end

          # pgqueue's own tables, idempotent so existing installs get them too.
          Enum.each(PgQueue.Cron.create_sql(), &repo.query!/1)
          repo.query!(PgQueue.Pause.create_sql())
          # And its version of pgmq's insert trigger, which existing installs
          # get the same way.
          repo.query!(notify_queue_listeners_sql())
          {:ok, install}
        end,
        timeout: 300_000
      )

    :ok
  end

  @doc false
  # Makes concurrent installs and boots (`PgQueue.Pause.ensure_table/1`) create
  # pgqueue's tables one at a time: two sessions running the same `CREATE TABLE
  # IF NOT EXISTS` at once can both find it missing, and one then fails with a
  # unique violation. Held until the caller's transaction ends, so the next
  # session sees what this one committed. The wait lasts as long as that
  # transaction, possibly a whole migration, hence the long timeout.
  @spec lock_ddl(module()) :: :ok
  def lock_ddl(repo) do
    repo.query!("SELECT pg_advisory_xact_lock(hashtext('pgqueue.ddl'))", [], timeout: 300_000)
    :ok
  end

  # pgmq's metadata table is the last thing a working install cannot exist
  # without; the install being transactional, its presence == pgmq installed.
  defp pgmq_installed?(repo) do
    %{rows: [[installed]]} =
      repo.query!(
        "SELECT EXISTS (SELECT 1 FROM information_schema.tables " <>
          "WHERE table_schema = 'pgmq' AND table_name = 'meta')"
      )

    installed
  end

  @doc """
  pgqueue's version of pgmq's `notify_queue_listeners()`, the trigger
  function that `enable_notify_insert` puts on a queue's table, which
  `install_pgmq/1` applies over the vendored one, on new and existing
  installs alike.

  pgmq's version updates the queue's throttle row on every insert. Once the
  throttle interval has passed, the first insert updates the row and keeps
  its lock until its transaction commits, and every insert into that queue
  meanwhile waits for that lock, only to find the interval no longer passed.
  A message sent in a long transaction, as a workflow's task sends its next
  messages, so holds up every other sender. This version skips the row
  while another transaction holds it: that transaction notifies when it
  commits, which is all the throttle allows anyway. Should it roll back,
  the queue's poll picks the messages up.
  """
  @spec notify_queue_listeners_sql() :: String.t()
  def notify_queue_listeners_sql do
    """
    CREATE OR REPLACE FUNCTION pgmq.notify_queue_listeners()
    RETURNS TRIGGER AS $$
    DECLARE
      queue_name_extracted TEXT := substring(TG_TABLE_NAME from 3);
      updated_count        INTEGER;
    BEGIN
      UPDATE pgmq.notify_insert_throttle AS t
      SET last_notified_at = clock_timestamp()
      FROM (
        SELECT queue_name FROM pgmq.notify_insert_throttle
        WHERE queue_name = queue_name_extracted
          AND (throttle_interval_ms = 0
               OR clock_timestamp() - last_notified_at >=
                  (throttle_interval_ms * INTERVAL '1 millisecond'))
        FOR UPDATE SKIP LOCKED
      ) AS due
      WHERE t.queue_name = due.queue_name;

      GET DIAGNOSTICS updated_count = ROW_COUNT;

      IF updated_count > 0 THEN
        PERFORM PG_NOTIFY('pgmq.' || TG_TABLE_NAME || '.' || TG_OP, NULL);
      END IF;

      RETURN NEW;
    END;
    $$ LANGUAGE plpgsql
    """
  end

  @doc "The vendored pgmq install SQL, read from `priv/sql/pgmq.sql`."
  @spec pgmq_sql() :: String.t()
  def pgmq_sql do
    :pgqueue
    |> Application.app_dir("priv/sql/pgmq.sql")
    |> File.read!()
  end

  # Splits a SQL script into the statements between top-level `;`, so each can be
  # sent through the extended protocol individually. A `;` inside a single-quoted
  # string, a double-quoted identifier, a comment, or a dollar-quoted body
  # (`$$ … $$` / `$tag$ … $tag$` — every pl/pgSQL function body in pgmq.sql) does
  # not terminate a statement. Comment text outside quotes is dropped, so a
  # comments-only trailing chunk does not become an (unrunnable) empty statement.
  @doc false
  @spec split_statements(String.t()) :: [String.t()]
  def split_statements(sql) when is_binary(sql), do: split_statements(sql, [], [])

  defp split_statements(<<>>, current, done) do
    [current | done]
    |> Enum.map(fn chunk ->
      chunk |> Enum.reverse() |> IO.iodata_to_binary() |> String.trim()
    end)
    |> Enum.reject(&(&1 == ""))
    |> Enum.reverse()
  end

  defp split_statements(<<?;, rest::binary>>, current, done),
    do: split_statements(rest, [], [current | done])

  defp split_statements(<<"--", rest::binary>>, current, done),
    do: split_statements(skip_line_comment(rest), [?\n | current], done)

  defp split_statements(<<"/*", rest::binary>>, current, done),
    do: split_statements(skip_block_comment(rest, 1), [?\s | current], done)

  defp split_statements(<<?', rest::binary>>, current, done) do
    {quoted, rest} = take_quoted(rest, ?', [?'])
    split_statements(rest, [quoted | current], done)
  end

  defp split_statements(<<?", rest::binary>>, current, done) do
    {quoted, rest} = take_quoted(rest, ?", [?"])
    split_statements(rest, [quoted | current], done)
  end

  defp split_statements(<<?$, _::binary>> = input, current, done) do
    case take_dollar_tag(input) do
      {:ok, tag, rest} ->
        {body, rest} = take_dollar_body(rest, tag, [tag])
        split_statements(rest, [body | current], done)

      :error ->
        <<char, rest::binary>> = input
        split_statements(rest, [char | current], done)
    end
  end

  defp split_statements(<<char, rest::binary>>, current, done),
    do: split_statements(rest, [char | current], done)

  defp skip_line_comment(<<?\n, rest::binary>>), do: rest
  defp skip_line_comment(<<_char, rest::binary>>), do: skip_line_comment(rest)
  defp skip_line_comment(<<>>), do: <<>>

  defp skip_block_comment(<<"*/", rest::binary>>, 1), do: rest
  defp skip_block_comment(<<"*/", rest::binary>>, depth), do: skip_block_comment(rest, depth - 1)
  defp skip_block_comment(<<"/*", rest::binary>>, depth), do: skip_block_comment(rest, depth + 1)
  defp skip_block_comment(<<_char, rest::binary>>, depth), do: skip_block_comment(rest, depth)
  defp skip_block_comment(<<>>, _depth), do: <<>>

  # Consumes through the closing quote, keeping doubled quotes (`''` / `""`)
  # inside the chunk. Returns the consumed chunk (quotes included) in order.
  defp take_quoted(<<q, q, rest::binary>>, q, acc), do: take_quoted(rest, q, [q, q | acc])
  defp take_quoted(<<q, rest::binary>>, q, acc), do: {Enum.reverse([q | acc]), rest}
  defp take_quoted(<<char, rest::binary>>, q, acc), do: take_quoted(rest, q, [char | acc])
  defp take_quoted(<<>>, _q, acc), do: {Enum.reverse(acc), <<>>}

  # `$$` or `$tag$` where tag follows identifier rules; anything else (e.g. a
  # positional `$1`) is not a dollar-quote opener.
  defp take_dollar_tag(<<?$, rest::binary>>) do
    case take_tag_chars(rest, []) do
      {chars, <<?$, rest::binary>>} ->
        {:ok, IO.iodata_to_binary([?$, Enum.reverse(chars), ?$]), rest}

      _no_closing_dollar ->
        :error
    end
  end

  defp take_tag_chars(<<char, rest::binary>>, acc)
       when char in ?a..?z or char in ?A..?Z or char == ?_ or
              (char in ?0..?9 and acc != []),
       do: take_tag_chars(rest, [char | acc])

  defp take_tag_chars(rest, acc), do: {acc, rest}

  defp take_dollar_body(input, tag, acc) do
    tag_size = byte_size(tag)

    case input do
      <<prefix::binary-size(^tag_size), rest::binary>> when prefix == tag ->
        {Enum.reverse([tag | acc]), rest}

      <<char, rest::binary>> ->
        take_dollar_body(rest, tag, [char | acc])

      <<>> ->
        {Enum.reverse(acc), <<>>}
    end
  end

  defp queues(opts), do: Keyword.get(opts, :queues, [])
end

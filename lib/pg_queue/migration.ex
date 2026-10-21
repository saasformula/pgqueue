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

  Configured queues are provisioned at boot by `PgQueue.Initializer`, so listing
  them in `up/1` is optional — it just provisions them up front at deploy time.
  """

  @doc """
  Installs pgmq (idempotent), creates the given queues, and installs the
  workflow-engine tables (`pgqueue.workflows` / `pgqueue.workflow_jobs`, see
  `PgQueue.Workflow`). Options:

    * `:queues` - queues to create up front (names, atoms or strings). Optional;
      configured queues are otherwise provisioned at boot by
      `PgQueue.Initializer`.
  """
  def up(opts \\ []) do
    repo = Ecto.Migration.repo()
    install_pgmq(repo)
    install_workflow_tables(repo)

    Enum.each(queues(opts), fn queue ->
      repo.query!("SELECT pgmq.create($1)", [to_string(queue)])
    end)
  end

  @doc """
  Drops the given queues. Leaves pgmq itself (and the workflow tables)
  installed, since other databases or apps in the same cluster may rely on them.
  """
  def down(opts \\ []) do
    repo = Ecto.Migration.repo()

    Enum.each(queues(opts), fn queue ->
      repo.query!("SELECT pgmq.drop_queue($1)", [to_string(queue)])
    end)
  end

  @doc """
  Creates the workflow-engine state tables in their own `pgqueue` schema
  (idempotent). The graph — membership, edges, dependency counters, terminal
  states and recorded outputs — lives here rather than inside pgmq messages, so
  gate checks are indexed lookups and pruning the pgmq archive cannot lose
  workflow state. Called by `up/0` and usable standalone (release `eval`, IEx)
  like `install_pgmq/1`.

  Re-running it also upgrades an existing install: columns added by later
  pgqueue versions are applied with `ADD COLUMN IF NOT EXISTS`. After upgrading
  pgqueue, call it from a new host migration.
  """
  @spec install_workflow_tables(module()) :: :ok
  def install_workflow_tables(repo) do
    statements = [
      "CREATE SCHEMA IF NOT EXISTS pgqueue",
      """
      CREATE TABLE IF NOT EXISTS pgqueue.workflows (
        id text PRIMARY KEY,
        unique_key text,
        context jsonb NOT NULL DEFAULT '{}'::jsonb,
        inserted_at timestamptz NOT NULL DEFAULT now()
      )
      """,
      # The hard workflow-level idempotency guarantee behind insert(unique_key:).
      """
      CREATE UNIQUE INDEX IF NOT EXISTS workflows_unique_key_idx
        ON pgqueue.workflows (unique_key) WHERE unique_key IS NOT NULL
      """,
      """
      CREATE TABLE IF NOT EXISTS pgqueue.workflow_jobs (
        workflow_id text NOT NULL REFERENCES pgqueue.workflows (id) ON DELETE CASCADE,
        name text NOT NULL,
        queue text NOT NULL,
        worker text NOT NULL,
        deps text[] NOT NULL DEFAULT '{}',
        remaining_deps integer NOT NULL DEFAULT 0,
        on_cancelled text NOT NULL DEFAULT 'cancel',
        on_discarded text NOT NULL DEFAULT 'cancel',
        schedule_in integer,
        state text NOT NULL DEFAULT 'pending'
          CONSTRAINT workflow_jobs_state CHECK (state IN ('pending', 'completed', 'cancelled', 'discarded')),
        error jsonb,
        recorded text,
        msg_id bigint,
        inserted_at timestamptz NOT NULL DEFAULT now(),
        settled_at timestamptz,
        PRIMARY KEY (workflow_id, name)
      )
      """,
      # Serves the "does this workflow still have live jobs?" roll-up and pruning.
      """
      CREATE INDEX IF NOT EXISTS workflow_jobs_pending_idx
        ON pgqueue.workflow_jobs (workflow_id) WHERE state = 'pending'
      """
    ]

    Enum.each(statements ++ upgrades(), &repo.query!(&1, [], timeout: 60_000))
    :ok
  end

  # Columns added after the tables first shipped. Each statement is idempotent,
  # so re-running `install_workflow_tables/1` (from a new host migration, or
  # `up/1`) upgrades an existing install in place.
  defp upgrades do
    [
      # Shared workflow state and its per-key reducers (PgQueue.Workflow.Reducer).
      "ALTER TABLE pgqueue.workflows ADD COLUMN IF NOT EXISTS state jsonb NOT NULL DEFAULT '{}'::jsonb",
      "ALTER TABLE pgqueue.workflows ADD COLUMN IF NOT EXISTS reducers jsonb NOT NULL DEFAULT '{}'::jsonb",
      # Routing: the router a job was added with, the dependents it chose when
      # it completed (NULL: all), and whether any path has reached a pending
      # job yet — true for rows from before routing, which every completed
      # dependency reached.
      "ALTER TABLE pgqueue.workflow_jobs ADD COLUMN IF NOT EXISTS router jsonb",
      "ALTER TABLE pgqueue.workflow_jobs ADD COLUMN IF NOT EXISTS routes text[]",
      "ALTER TABLE pgqueue.workflow_jobs ADD COLUMN IF NOT EXISTS triggered boolean NOT NULL DEFAULT true",
      # Cycles: each job's payload (the message is only its wake-up signal, so
      # a loop or retry can re-run a job whatever became of its message), the
      # sender of a sent job (dropped when its sender re-runs), and the
      # workflow's loop count against its recursion limit (NULL: default).
      "ALTER TABLE pgqueue.workflow_jobs ADD COLUMN IF NOT EXISTS payload jsonb",
      "ALTER TABLE pgqueue.workflow_jobs ADD COLUMN IF NOT EXISTS sent_by text",
      "ALTER TABLE pgqueue.workflows ADD COLUMN IF NOT EXISTS loops integer NOT NULL DEFAULT 0",
      "ALTER TABLE pgqueue.workflows ADD COLUMN IF NOT EXISTS recursion_limit integer",
      # Human-in-the-loop: why a job is paused (an interrupt/1 call or a
      # breakpoint), the answers resume/3 gave it, its static breakpoints, and
      # whether its before-breakpoint was passed in the current run.
      "ALTER TABLE pgqueue.workflow_jobs ADD COLUMN IF NOT EXISTS interrupt jsonb",
      "ALTER TABLE pgqueue.workflow_jobs ADD COLUMN IF NOT EXISTS resumes jsonb NOT NULL DEFAULT '[]'::jsonb",
      "ALTER TABLE pgqueue.workflow_jobs ADD COLUMN IF NOT EXISTS breakpoints text[] NOT NULL DEFAULT '{}'",
      "ALTER TABLE pgqueue.workflow_jobs ADD COLUMN IF NOT EXISTS passed_before boolean NOT NULL DEFAULT false",
      # Time travel: the workflow's current step, the step that settled each
      # job, and the append-only checkpoint log (LangGraph's checkpoints).
      "ALTER TABLE pgqueue.workflows ADD COLUMN IF NOT EXISTS step integer NOT NULL DEFAULT 0",
      "ALTER TABLE pgqueue.workflow_jobs ADD COLUMN IF NOT EXISTS settled_step integer",
      """
      CREATE TABLE IF NOT EXISTS pgqueue.workflow_checkpoints (
        workflow_id text NOT NULL REFERENCES pgqueue.workflows (id) ON DELETE CASCADE,
        step integer NOT NULL,
        source text NOT NULL,
        name text,
        writes jsonb,
        state jsonb,
        loops integer NOT NULL DEFAULT 0,
        settled jsonb NOT NULL DEFAULT '{}'::jsonb,
        inserted_at timestamptz NOT NULL DEFAULT clock_timestamp(),
        PRIMARY KEY (workflow_id, step)
      )
      """,
      # Streaming: the workflow's event log — one `step` event per checkpoint
      # and the `custom` events jobs emit — read by events/2 and stream/2 and
      # announced on commit over LISTEN/NOTIFY.
      """
      CREATE TABLE IF NOT EXISTS pgqueue.workflow_events (
        id bigserial PRIMARY KEY,
        workflow_id text NOT NULL REFERENCES pgqueue.workflows (id) ON DELETE CASCADE,
        kind text NOT NULL,
        step integer,
        name text,
        data jsonb,
        inserted_at timestamptz NOT NULL DEFAULT clock_timestamp()
      )
      """,
      "CREATE INDEX IF NOT EXISTS workflow_events_workflow_idx ON pgqueue.workflow_events (workflow_id, id)",
      # Caching: each job's cache policy, and the cached results shared by
      # every workflow, keyed by worker and input hash.
      "ALTER TABLE pgqueue.workflow_jobs ADD COLUMN IF NOT EXISTS cache jsonb",
      """
      CREATE TABLE IF NOT EXISTS pgqueue.workflow_cache (
        worker text NOT NULL,
        key text NOT NULL,
        result text NOT NULL,
        inserted_at timestamptz NOT NULL DEFAULT now(),
        expires_at timestamptz,
        PRIMARY KEY (worker, key)
      )
      """,
      # The `skipped` terminal state (a job no path reached). Swapped only once,
      # so re-running the installer does not re-validate the table each time.
      """
      DO $$
      BEGIN
        IF NOT EXISTS (
          SELECT 1 FROM pg_constraint
          WHERE conrelid = 'pgqueue.workflow_jobs'::regclass
            AND conname = 'workflow_jobs_state'
            AND pg_get_constraintdef(oid) LIKE '%skipped%'
        ) THEN
          ALTER TABLE pgqueue.workflow_jobs DROP CONSTRAINT IF EXISTS workflow_jobs_state;
          ALTER TABLE pgqueue.workflow_jobs ADD CONSTRAINT workflow_jobs_state
            CHECK (state IN ('pending', 'completed', 'skipped', 'cancelled', 'discarded'));
        END IF;
      END
      $$
      """
    ]
  end

  @doc "Drops the workflow-engine tables and their `pgqueue` schema."
  @spec drop_workflow_tables(module()) :: :ok
  def drop_workflow_tables(repo) do
    repo.query!("DROP TABLE IF EXISTS pgqueue.workflow_jobs")
    repo.query!("DROP TABLE IF EXISTS pgqueue.workflows")
    repo.query!("DROP SCHEMA IF EXISTS pgqueue")
    :ok
  end

  @doc """
  Installs the vendored pgmq SQL into `repo`'s database, in its own `pgmq`
  schema. Runs in a transaction: a no-op when pgmq is already installed, an
  all-or-nothing install when it is absent — so calling it repeatedly is safe.
  Usable from a migration, a release `eval`, IEx, or `mix pgqueue.install`.
  `repo` must already be started.
  """
  @spec install_pgmq(module()) :: :ok
  def install_pgmq(repo) do
    {:ok, _} =
      repo.transaction(
        fn ->
          if pgmq_installed?(repo) do
            :already_installed
          else
            pgmq_sql()
            |> split_statements()
            |> Enum.each(&repo.query!(&1, [], timeout: 60_000))

            :installed
          end
        end,
        timeout: 300_000
      )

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

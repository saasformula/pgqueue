defmodule PgQueue.Pgmq do
  @moduledoc """
  Thin client over [pgmq](https://pgmq.github.io/pgmq/).

  Every queue operation calls a `pgmq.*` SQL function — nothing here reimplements
  the queue. pgmq owns claiming (`FOR UPDATE SKIP LOCKED`), the visibility
  timeout, the `read_ct` retry counter, `clock_timestamp()` arithmetic and the
  archive:

    * `create/1` / `drop/1` — provision a queue (`pgmq.create` / `pgmq.drop_queue`),
      which creates the per-queue tables `pgmq.q_<name>` and `pgmq.a_<name>`;
      `create/1` also adds the indexes unique jobs use and announces the
      queue on `queue_created_channel/0`;
    * `list_queues/0` — `pgmq.list_queues`, the names of every queue;
    * `send/3` / `send_batch/3` — `pgmq.send` / `pgmq.send_batch`;
    * `send_unique/4` — `pgmq.send`'s insert with `ON CONFLICT DO NOTHING`
      against the queue's unique index (see `PgQueue.Unique`);
    * `read/3` — `pgmq.read` (claims up to `qty`, hides them for `vt` seconds,
      bumps `read_ct`; best-effort FIFO);
    * `read_grouped_head/3` / `create_fifo_index/1` — pgmq's strict-FIFO
      grouped reads (`pgmq.read_grouped_head`, one in-flight message per
      `x-pgmq-group`) and the supporting headers index;
    * `delete/2` — `pgmq.delete`;
    * `archive/4` — stamps the Oban-style terminal `status` and `metadata` onto
      the message and moves it with `pgmq.archive`, in one statement. pgmq's
      archive table has no such columns, so the outcome is carried inside the
      message JSON (under reserved keys) and read back by `archived/1`;
    * `set_vt/3` / `snooze/3` — `pgmq.set_vt` (snooze also rolls back the `read_ct`
      the claim added, in the same statement, since pgmq has no snooze primitive);
    * `renew/4` / `release/2` — a running job's claim, kept alive by its
      heartbeat and handed back when its producer shuts down: each one
      `UPDATE` of the queue's table, since `pgmq.set_vt` reads the message back
      and takes one message at a time;
    * `purge/1` / `metrics/1` — `pgmq.purge_queue` / `pgmq.metrics`;
    * `enable_notify/2` / `notify/1` / `notify_channel/1` — pgmq's throttled
      insert NOTIFY trigger (`pgmq.enable_notify_insert`) plus a manual nudge on
      the same channel, listened to by `PgQueue.Notifier`.

  Introspection helpers (`list/1`, `archived/1`, `queued_matching/3`,
  `archived_matching/3`, `prune_archive/2`, …) read pgmq's per-queue tables
  directly, since pgmq exposes no function for them.

  The repo comes from `config :pgqueue, PgQueue, repo:`. pgmq must already be
  installed on its database (`PgQueue.Migration`), and a queue must exist before
  anything is sent to it (`PgQueue.Initializer` creates the configured ones at
  boot).
  """

  alias PgQueue.Config

  @type queue :: atom() | String.t()
  @type message :: %{
          msg_id: integer(),
          read_ct: integer(),
          enqueued_at: DateTime.t(),
          vt: DateTime.t(),
          message: map(),
          headers: map() | nil
        }

  # pgmq's reserved header assigning a message to a FIFO group (see
  # https://pgmq.github.io/pgmq/latest/fifo-queues/). Messages without it fall
  # into one shared default group on grouped reads.
  @group_header "x-pgmq-group"

  # The header carrying a unique job's key (see `PgQueue.Unique`), and the
  # index expression and predicate over it: unique on each queue table, by
  # key and `enqueued_at` on each archive. Messages without the header have
  # no entry in either. The key is a UUID, indexed as one: 16 bytes an entry
  # rather than the text's 36.
  @unique_header "x-pgqueue-unique"
  @unique_key "((headers ->> '#{@unique_header}')::uuid)"
  @has_unique_key "headers ? '#{@unique_header}'"

  # Reserved message keys carrying the Oban-style terminal state that pgmq's
  # archive table can't hold on its own. Stamped by `archive/4`, read by
  # `archived/1`, and stripped back out so the job payload stays clean. Stored
  # data, read by other tools too: renaming one orphans what is already stamped.
  @status_key "__pgqueue_status"
  @metadata_key "__pgqueue_meta"

  # `create/1` announces each queue here, for `PgQueue.Discovery`.
  @queue_created_channel "pgqueue.queue_created"
  # `signal/1` asks every node for a change here, for `PgQueue.QueueManager`.
  @signal_channel "pgqueue.signal"

  # What `row_to_message/1` and `row_to_archived/1` decode, in column order.
  @message_columns "msg_id, read_ct, enqueued_at, vt, message, headers"
  @archive_columns "msg_id, read_ct, message, archived_at"

  # ── Queue provisioning ──

  @doc """
  Creates `queue` and its archive if absent (idempotent). Wraps `pgmq.create`.

  It also builds the indexes unique jobs use when missing or invalid (see
  `PgQueue.Unique`), and sends the queue's name on `queue_created_channel/0`,
  delivered when the transaction commits, so every instance whose config has
  a matching prefix entry starts reading the queue at once (see
  `PgQueue.Discovery`).

  A queue that has it all, or whose indexes are being built concurrently, is
  left as it is, without a lock on its tables.
  """
  @spec create(queue()) :: :ok
  def create(queue) do
    name = to_string(queue)

    if valid_name?(name) and provisioned?(name) do
      query!("SELECT pg_notify($1, $2)", [@queue_created_channel, name])
      :ok
    else
      provision(name, fn ->
        ddl!("SELECT pgmq.create($1), pg_notify($2, $1)", [name, @queue_created_channel])
      end)
    end
  end

  # Whether `create/1` has nothing to do. Asked first, as every boot creates
  # every configured queue and `IF NOT EXISTS` locks the tables regardless:
  # during a concurrent build of an index it would wait for that build, the
  # queue's sends and claims waiting behind it, and could deadlock with it.
  # That build leaves a valid index, or an invalid one for the next `create/1`.
  defp provisioned?(name) do
    sql = """
    SELECT to_regclass($1) IS NOT NULL AND to_regclass($2) IS NOT NULL AND (
      (SELECT count(*) = 2 FROM pg_index
       WHERE indisvalid AND indexrelid IN (to_regclass($3), to_regclass($4)))
      OR EXISTS (SELECT 1 FROM pg_stat_progress_create_index
                 WHERE datname = current_database() AND command LIKE '%CONCURRENTLY'
                   AND index_relid IN (to_regclass($3), to_regclass($4))))
    """

    tables = ["pgmq.q_#{name}", "pgmq.a_#{name}"]
    %{rows: [[provisioned?]]} = query!(sql, tables ++ Enum.map(tables, &(&1 <> "_unique_idx")))
    provisioned?
  end

  # pgmq.create, then the unique jobs' indexes, in one transaction: the queue
  # lock pgmq.create takes is held until the transaction ends, so concurrent
  # creates of a queue (every node booting at once) build its indexes one
  # after the other instead of racing to the same index name. No timeout: the
  # first build reads the whole archive, the other nodes wait for it, and cut
  # short it would start over, and fail the boot, at every restart.
  defp provision(name, create) do
    transaction(
      fn ->
        create.()

        # pgmq takes names pgqueue cannot build table names from (see
        # `valid_name?/1`): those get no indexes, rather than an error.
        if valid_name?(name) do
          Enum.each(unique_indexes_sql(name), &ddl!(&1, []))
          rebuild_invalid_indexes(name)
        end
      end,
      timeout: :infinity
    )

    :ok
  end

  # A concurrent build that failed leaves an invalid index behind: `IF NOT
  # EXISTS` takes it for built, and unique inserts cannot use it. None is still
  # being built here, as pgmq.create waits for that on both tables.
  defp rebuild_invalid_indexes(name) do
    %{rows: rows} =
      query!(
        "SELECT indexrelid::regclass::text FROM pg_index WHERE NOT indisvalid " <>
          "AND indexrelid IN (to_regclass($1), to_regclass($2))",
        ["pgmq.q_#{name}_unique_idx", "pgmq.a_#{name}_unique_idx"]
      )

    Enum.each(rows, fn [index] -> ddl!("REINDEX INDEX #{index}", []) end)
  end

  defp ddl!(sql, params), do: repo().query!(sql, params, timeout: :infinity)

  @doc false
  # The DDL of the indexes unique jobs use on `queue`, each `IF NOT EXISTS`.
  # With `concurrently: true` they are built without holding the queue's
  # writes, which only works outside a transaction.
  @spec unique_indexes_sql(queue(), keyword()) :: [String.t()]
  def unique_indexes_sql(queue, opts \\ []) do
    name = safe_name!(queue)
    concurrently = if Keyword.get(opts, :concurrently, false), do: "CONCURRENTLY ", else: ""

    [
      "CREATE UNIQUE INDEX #{concurrently}IF NOT EXISTS q_#{name}_unique_idx " <>
        "ON pgmq.q_#{name} (#{@unique_key}) WHERE #{@has_unique_key}",
      "CREATE INDEX #{concurrently}IF NOT EXISTS a_#{name}_unique_idx " <>
        "ON pgmq.a_#{name} (#{@unique_key}, enqueued_at) WHERE #{@has_unique_key}"
    ]
  end

  @doc "The NOTIFY channel `create/1` sends a new queue's name on."
  @spec queue_created_channel() :: String.t()
  def queue_created_channel, do: @queue_created_channel

  @doc "The NOTIFY channel `signal/1` sends on, which every `PgQueue.Notifier` LISTENs on."
  @spec signal_channel() :: String.t()
  def signal_channel, do: @signal_channel

  @doc """
  Sends `payload` to every node with `notify: true` (when the transaction
  commits). `PgQueue.start_queue/2` and `stop_queue/2` use it.
  """
  @spec signal(String.t()) :: :ok
  def signal(payload) do
    query!("SELECT pg_notify($1, $2)", [@signal_channel, payload])
    :ok
  end

  @doc "The names of every queue in the database. Wraps `pgmq.list_queues`."
  @spec list_queues() :: [String.t()]
  def list_queues do
    soft_query("SELECT queue_name FROM pgmq.list_queues()").rows
    |> Enum.map(fn [name] -> name end)
  end

  @doc """
  Whether `queue`'s message table exists. `PgQueue.Discovery` asks before it
  starts a queue it was only told about.
  """
  @spec exists?(queue()) :: boolean()
  def exists?(queue) do
    %{rows: [[exists?]]} =
      query!("SELECT to_regclass($1::text) IS NOT NULL", ["pgmq." <> queue_table(queue)])

    exists?
  end

  # The helpers below work on a queue that is already read. With `create: true`
  # (the default, for configured queues) they create it when it is missing,
  # without announcing it. With `create: false` (queues created at runtime,
  # which their owner may drop at any moment) a missing queue is `:absent`:
  # creating it here would bring a dropped queue back for good.
  defp ensure_exists(name, opts) do
    cond do
      exists?(name) ->
        :ok

      Keyword.get(opts, :create, true) ->
        provision(name, fn -> ddl!("SELECT pgmq.create($1)", [name]) end)

      true ->
        :absent
    end
  end

  @doc "Drops `queue` and its archive table. Wraps `pgmq.drop_queue`."
  @spec drop(queue()) :: :ok
  def drop(queue) do
    query!("SELECT pgmq.drop_queue($1)", [to_string(queue)])
    :ok
  end

  # ── Sending ──

  @doc """
  Enqueues `payload` (a map) on `queue`, returning the new `msg_id`. Wraps
  `pgmq.send`. The queue must already exist.

  ## Options
    * `:delay` - seconds to keep the message invisible before it can be read
      (default `0`).
    * `:group` - FIFO group for grouped reads, stored as the `x-pgmq-group`
      header (default none).
  """
  @spec send(queue(), map(), keyword()) :: {:ok, integer()}
  def send(queue, payload, opts \\ []) do
    name = to_string(queue)
    delay = Keyword.get(opts, :delay, 0)
    headers = send_headers(opts)

    # The `$2::jsonb` cast makes Postgrex encode the parameter with its jsonb
    # codec, so the payload must go over as a map — a pre-encoded JSON string
    # would be stored as a jsonb *string* (double-encoded), not an object.
    %{rows: [[msg_id]]} =
      query!(
        "SELECT pgmq.send($1, $2::jsonb, $3::jsonb, " <>
          "clock_timestamp() + make_interval(secs => $4::integer))",
        [name, payload, headers, to_int(delay)],
        :cached
      )

    {:ok, msg_id}
  end

  defp send_headers(opts) do
    case Keyword.get(opts, :group) do
      nil -> nil
      group -> %{@group_header => to_string(group)}
    end
  end

  @doc """
  Enqueues `payload` on `queue` as a unique job with `key` (see
  `PgQueue.Unique`) — unless a job with that key counts: one still on the
  queue, or, with `:finished`, one archived with one of those outcomes
  within `:period`. Returns `{:ok, msg_id}`, or `{:conflict, msg_id}` naming
  the job that holds the key (`nil` in the rare case it left the queue
  before it could be read).

  It is `pgmq.send`'s insert with `ON CONFLICT DO NOTHING` against the
  queue's unique index, in one statement that also returns the holder's id
  on a conflict. With `:finished`, that statement also looks in the archive,
  and a second one looks again — in the caller's transaction, or in one of
  its own — and withdraws the new job when a holder was archived while the
  first waited on it. `key` must be a UUID: it is indexed as one.

  ## Options
    * `:delay` / `:group` - as in `send/3`.
    * `:finished` - the outcomes (`"completed"`, `"cancelled"`,
      `"discarded"`) of archived jobs that count (default `[]`: only queued
      jobs do).
    * `:period` - how long, in seconds from its enqueueing, an archived job
      counts, or `:infinity` (the default).
  """
  @spec send_unique(queue(), map(), String.t(), keyword()) ::
          {:ok, integer()} | {:conflict, integer() | nil}
  def send_unique(queue, payload, key, opts \\ []) do
    name = to_string(queue)
    headers = Map.put(send_headers(opts) || %{}, @unique_header, key)
    delay = to_int(Keyword.get(opts, :delay, 0))

    case Keyword.get(opts, :finished, []) do
      [] ->
        insert_unique(name, payload, headers, delay, key, nil)

      statuses ->
        finished = %{statuses: statuses, period: Keyword.get(opts, :period, :infinity)}

        # Both statements commit together, so a withdrawn job is never seen.
        transaction(fn ->
          with {:ok, msg_id} <- insert_unique(name, payload, headers, delay, key, finished) do
            withdraw_if_finished(name, msg_id, key, finished)
          end
        end)
    end
  rescue
    error in Postgrex.Error ->
      case error do
        %{postgres: %{code: :invalid_column_reference}} ->
          reraise ArgumentError,
                  "PgQueue: queue #{inspect(to_string(queue))} has no index for unique jobs: " <>
                    "it was created before pgqueue had them, or not through " <>
                    "PgQueue.Pgmq.create/1. Run PgQueue.Pgmq.create/1 on it (idempotent; " <>
                    "PgQueue.Initializer does for configured queues at boot).",
                  __STACKTRACE__

        _other ->
          reraise error, __STACKTRACE__
      end
  end

  @doc false
  # The lock `PgQueue.insert_all/2` holds until its transaction ends when it
  # sends unique jobs: `:shared` by the calls that run side by side,
  # `:exclusive` by one that runs again after a deadlock.
  @spec lock_unique_batches(:shared | :exclusive) :: :ok
  def lock_unique_batches(mode) do
    function =
      case mode do
        :shared -> "pg_advisory_xact_lock_shared"
        :exclusive -> "pg_advisory_xact_lock"
      end

    query!("SELECT #{function}(hashtext('pgqueue.unique_batches'))", [], :cached)
    :ok
  end

  # One statement: insert the job unless its key is held — by a queued job
  # (the unique index) or, with `finished`, an archived one that counts —
  # else return the holder's id, the queued one first. `found` is 0 for the
  # job inserted, 1 for a queued holder and 2 for an archived one.
  defp insert_unique(name, payload, headers, delay, key, finished) do
    queue_table = "pgmq." <> queue_table(name)
    archive_table = "pgmq." <> archive_table(name)
    {queued, archived, params} = holders_where("$4", finished, 5)

    {unless_archived, archived_holder} =
      case archived do
        nil ->
          {"", ""}

        archived ->
          {"\n  WHERE NOT EXISTS (SELECT 1 FROM #{archive_table} WHERE #{archived})",
           "\nUNION ALL\n(SELECT msg_id, 2 FROM #{archive_table} " <>
             "WHERE #{archived} AND NOT EXISTS (SELECT 1 FROM inserted) " <>
             "ORDER BY enqueued_at DESC LIMIT 1)"}
      end

    sql = """
    WITH inserted AS (
      INSERT INTO #{queue_table} (vt, message, headers)
      SELECT clock_timestamp() + make_interval(secs => $3::integer), $1::jsonb, $2::jsonb#{unless_archived}
      ON CONFLICT (#{@unique_key}) WHERE #{@has_unique_key} DO NOTHING
      RETURNING msg_id
    )
    SELECT msg_id, 0 AS found FROM inserted
    UNION ALL
    SELECT msg_id, 1 FROM #{queue_table} WHERE #{queued} AND NOT EXISTS (SELECT 1 FROM inserted)#{archived_holder}
    ORDER BY found LIMIT 1
    """

    case query!(sql, [payload, headers, delay, key | params]) do
      %{rows: [[msg_id, 0]]} -> {:ok, msg_id}
      %{rows: [[msg_id, _found]]} -> {:conflict, msg_id}
      %{rows: []} -> {:conflict, holder(name, key, finished)}
    end
  end

  # The insert gave way to a job that committed while it waited, after its
  # snapshot was taken: a statement of its own, so a snapshot of its own,
  # finds it. `nil` if it is already gone too.
  defp holder(name, key, finished) do
    {queued, archived, params} = holders_where("$1", finished, 2)

    archived_holder =
      if archived,
        do:
          "\nUNION ALL\n(SELECT msg_id, 2 FROM pgmq.#{archive_table(name)} " <>
            "WHERE #{archived} ORDER BY enqueued_at DESC LIMIT 1)",
        else: ""

    sql =
      "SELECT msg_id, 1 AS found FROM pgmq.#{queue_table(name)} WHERE #{queued}" <>
        "#{archived_holder}\nORDER BY found LIMIT 1"

    case query!(sql, [key | params]) do
      %{rows: [[msg_id, _found]]} -> msg_id
      %{rows: []} -> nil
    end
  end

  # The second look at the archive, in a statement of its own and so with a
  # snapshot taken after the insert: a holder archived while the insert
  # waited on its queue row — in no snapshot of the insert's — shows here,
  # and the new job is deleted before it commits, unseen by any producer.
  defp withdraw_if_finished(name, msg_id, key, finished) do
    {_queued, archived, params} = holders_where("$1", finished, 3)

    sql = """
    WITH holder AS (
      SELECT msg_id FROM pgmq.#{archive_table(name)} WHERE #{archived}
      ORDER BY enqueued_at DESC LIMIT 1
    ), withdrawn AS (
      DELETE FROM pgmq.#{queue_table(name)} WHERE msg_id = $2 AND EXISTS (SELECT 1 FROM holder)
    )
    SELECT msg_id FROM holder
    """

    case query!(sql, [key, msg_id | params]) do
      %{rows: []} -> {:ok, msg_id}
      %{rows: [[holder_id]]} -> {:conflict, holder_id}
    end
  end

  # The WHERE clauses that find the messages holding the key in `key_ref`:
  # on the queue table, and — when finished jobs count — on the archive,
  # whose params are numbered from `$next`. An archived message counts with
  # one of the outcomes, or with none (archived by something other than
  # `archive/5`, or by a version that stamped it afterwards), and enqueued
  # within the period. The key goes through `text`, as Postgrex would take a
  # `uuid` parameter in its 16-byte form only.
  defp holders_where(key_ref, nil, _next),
    do: {"#{@unique_key} = #{key_ref}::text::uuid AND #{@has_unique_key}", nil, []}

  defp holders_where(key_ref, %{statuses: statuses, period: period}, next) do
    {queued, nil, []} = holders_where(key_ref, nil, next)

    {outcome, params} =
      if Enum.sort(statuses) == ["cancelled", "completed", "discarded"] do
        {"", []}
      else
        {" AND (NOT (message ? '#{@status_key}') OR " <>
           "message ->> '#{@status_key}' = ANY($#{next}::text[]))", [statuses]}
      end

    {since, params} =
      case period do
        :infinity ->
          {"", params}

        seconds ->
          {" AND enqueued_at >= clock_timestamp() - " <>
             "make_interval(secs => $#{next + length(params)}::integer)", params ++ [seconds]}
      end

    {queued, queued <> outcome <> since, params}
  end

  @doc """
  Enqueues many `payloads` on `queue` in one statement, returning the new
  `msg_id`s in order. Wraps `pgmq.send_batch`. The queue must already exist.

  ## Options
    * `:delay` - seconds to keep every message invisible before it can be read
      (default `0`); pgmq takes one delay per batch.
    * `:groups` - one FIFO group per payload, in the same order, each stored
      as that message's `x-pgmq-group` header; `nil` for a message without
      one (default none).
  """
  @spec send_batch(queue(), [map()], keyword()) :: {:ok, [integer()]}
  def send_batch(queue, payloads, opts \\ [])

  def send_batch(_queue, [], _opts), do: {:ok, []}

  def send_batch(queue, payloads, opts) when is_list(payloads) do
    name = to_string(queue)
    delay = Keyword.get(opts, :delay, 0)
    headers = batch_headers(Keyword.get(opts, :groups), length(payloads))

    %{rows: rows} =
      query!(
        "SELECT pgmq.send_batch($1, $2::jsonb[], $3::jsonb[], $4::integer)",
        [name, payloads, headers, to_int(delay)],
        :cached
      )

    {:ok, Enum.map(rows, fn [msg_id] -> msg_id end)}
  end

  defp batch_headers(nil, _count), do: nil

  defp batch_headers(groups, count) when is_list(groups) and length(groups) == count do
    Enum.map(groups, &send_headers(group: &1))
  end

  defp batch_headers(groups, count) do
    raise ArgumentError,
          "send_batch/3 needs one group per payload (#{count}), got: #{inspect(groups)}"
  end

  # ── Claiming / acking ──

  @doc """
  Claims up to `qty` visible messages on `queue`, hiding each for `vt_seconds` and
  incrementing its `read_ct`. Returns the claimed messages, oldest first by
  `msg_id`. Wraps `pgmq.read`.

  Per pgmq's docs this ordering is **best-effort FIFO only**: invisible
  messages (delayed, snoozed, in a retry backoff, or claimed by another
  consumer) are skipped, so a later message can be processed before an earlier
  one. For strict per-group ordering use `read_grouped_head/4`.

  ## Options

  `read/4` and `read_grouped_head/4` take:

    * `:unless_paused` - claim nothing while the queue is paused
      (`PgQueue.pause_queue/1`). The pause is read in the claiming statement,
      which asks pgmq for no message while it holds (default `false`).
      Producers pass it; `PgQueue.drain_queue/2` does not.
  """
  @spec read(queue(), non_neg_integer(), pos_integer(), keyword()) :: [message()]
  def read(queue, vt_seconds, qty, opts \\ []), do: claim("read", queue, vt_seconds, qty, opts)

  @doc """
  Claims at most **one message per FIFO group** — each group's head (lowest
  `msg_id`), and only when that head is visible — hiding claimed messages for
  `vt_seconds`. Wraps `pgmq.read_grouped_head`.

  This is pgmq's strict-FIFO primitive: the head is computed over *all* of a
  group's messages regardless of visibility, so while a group's head is
  executing, snoozed, or waiting out a retry backoff, the entire group waits —
  a later message can never overtake it. Messages sent without a `:group`
  share one default group. See https://pgmq.github.io/pgmq/latest/fifo-queues/.

  Takes the options of `read/4`.
  """
  @spec read_grouped_head(queue(), non_neg_integer(), pos_integer(), keyword()) :: [message()]
  def read_grouped_head(queue, vt_seconds, qty, opts \\ []),
    do: claim("read_grouped_head", queue, vt_seconds, qty, opts)

  # `pgmq.read` and `pgmq.read_grouped_head` share a signature and a row shape.
  defp claim(function, queue, vt_seconds, qty, opts) do
    messages(
      "SELECT #{@message_columns} FROM pgmq.#{function}($1, $2::integer, #{claim_qty(opts)})",
      [to_string(queue), to_int(vt_seconds), qty],
      :cached
    )
  end

  # Both functions claim with `LIMIT qty`, so a paused queue asks for 0.
  defp claim_qty(opts) do
    if Keyword.get(opts, :unless_paused, false) do
      "CASE WHEN EXISTS (SELECT 1 FROM #{PgQueue.Pause.table()} WHERE name = $1) " <>
        "THEN 0 ELSE $3::integer END"
    else
      "$3::integer"
    end
  end

  @doc """
  Creates pgmq's GIN index on the queue's `headers` column (idempotent),
  recommended before heavy grouped/FIFO reads. Wraps `pgmq.create_fifo_index`.
  The queue is created when missing, unless `create: false` is given: then a
  missing queue is left alone and the result is `:absent`.
  """
  @spec create_fifo_index(queue(), keyword()) :: :ok | :absent
  def create_fifo_index(queue, opts \\ []) do
    name = to_string(queue)

    with :ok <- ensure_exists(name, opts) do
      # Not even asked for when it is there: see `provisioned?/1`.
      query!(
        "SELECT pgmq.create_fifo_index($1) WHERE to_regclass($2) IS NULL",
        [name, "pgmq.#{queue_table(name)}_fifo_idx"]
      )

      :ok
    end
  end

  @doc """
  Deletes (acknowledges) a message without archiving it. Wraps `pgmq.delete`.

  Returns whether *this* call removed the message: `false` when it was already
  gone, or, given `:enqueued_at`, when the message with this `msg_id` is not
  the one enqueued then. A caller that deletes the message in the transaction
  acting on it can roll back on `false`: another execution of the message
  already acknowledged it.

  ## Options

  `delete/3`, `archive/5`, `set_vt/4` and `snooze/4` all take:

    * `:enqueued_at` - the claimed message's `enqueued_at`. The call then only
      touches the message that has both this `msg_id` and this timestamp. A
      queue that was dropped and created again under the same name numbers
      its messages from 1 again, so a job still running from the old queue
      would otherwise acknowledge whichever new message has its `msg_id`.
  """
  @spec delete(queue(), integer(), keyword()) :: boolean()
  def delete(queue, msg_id, opts \\ []) do
    name = to_string(queue)
    result = on_message(name, "pgmq.delete($1, $2::bigint)", [name, msg_id], opts)
    match?(%{rows: [[true]]}, result)
  end

  @doc """
  Archives a message with a terminal `status` (`"completed"`, `"cancelled"` or
  `"discarded"`) and a `metadata` map. Wraps `pgmq.archive`, and stamps the
  status and metadata onto the message JSON (pgmq's archive table has no columns
  for them), so `archived/1` can report the outcome. Both happen in one
  statement: a caller killed at any point leaves the message either on the queue
  or archived with its outcome.

  The stamp only lands when the message has no status yet — first stamp
  wins. So when a job is archived externally (e.g. an extension cancelling a
  whole workflow) while it is executing, the job's own late outcome cannot
  overwrite the cancellation. One archived externally without a status gets this
  one. Returns whether *this* call moved the message to the archive (`false`
  when it was already gone). Takes `:enqueued_at` (see `delete/3`).
  """
  @spec archive(queue(), integer(), String.t(), map(), keyword()) :: boolean()
  def archive(queue, msg_id, status, metadata \\ %{}, opts \\ []) do
    name = to_string(queue)
    stamp = %{@status_key => status, @metadata_key => metadata}
    {same_message, params} = same_message(opts, [name, msg_id, stamp])

    # The message is stamped on the queue and moved from there: `pgmq.archive`
    # is VOLATILE, so it sees the row as this statement's UPDATE left it, and
    # is called on the `msg_id` that UPDATE returns, so only after it.
    result =
      query!(
        """
        WITH stamped AS (
          UPDATE pgmq.#{queue_table(name)}
          SET message = CASE
            WHEN message ? '#{@status_key}' THEN message
            ELSE message || $3::jsonb
          END
          WHERE msg_id = $2::bigint#{same_message}
          RETURNING msg_id
        )
        SELECT pgmq.archive($1, msg_id) FROM stamped
        """,
        params,
        :cached
      )

    moved? = match?(%{rows: [[true]]}, result)
    if not moved?, do: stamp_archived(name, msg_id, stamp, opts)
    moved?
  end

  # Stamps a message that was already archived, unless it has a status. Its own
  # statement, not a part of the one above: that one may have waited for the
  # transaction archiving the message, whose archived row it can't see.
  defp stamp_archived(name, msg_id, stamp, opts) do
    {same_message, params} = same_message(opts, [msg_id, stamp])

    query!(
      """
      UPDATE pgmq.#{archive_table(name)}
      SET message = message || $2::jsonb
      WHERE msg_id = $1 AND NOT (message ? '#{@status_key}')#{same_message}
      """,
      params
    )
  end

  @doc """
  Reschedules a message to become visible `vt_seconds` from now. Wraps
  `pgmq.set_vt`. Takes `:enqueued_at` (see `delete/3`).
  """
  @spec set_vt(queue(), integer(), non_neg_integer(), keyword()) :: :ok
  def set_vt(queue, msg_id, vt_seconds, opts \\ []) do
    name = to_string(queue)

    on_message(
      name,
      "pgmq.set_vt($1, $2::bigint, $3::integer)",
      [name, msg_id, to_int(vt_seconds)],
      opts
    )

    :ok
  end

  @doc """
  Reschedules a message `vt_seconds` into the future and rolls back the `read_ct`
  bump the current claim added, so a snooze does not consume a retry attempt.

  pgmq has no snooze primitive, so this is `pgmq.set_vt` plus a `read_ct`
  decrement on the queue table, in one statement: a caller killed at any point
  leaves both done or neither. Takes `:enqueued_at` (see `delete/3`).
  """
  @spec snooze(queue(), integer(), non_neg_integer(), keyword()) :: :ok
  def snooze(queue, msg_id, vt_seconds, opts \\ []) do
    name = to_string(queue)
    {same_message, params} = same_message(opts, [name, msg_id, to_int(vt_seconds)])

    # The UPDATE comes first and feeds `pgmq.set_vt`, which is VOLATILE and so
    # sees the row as the UPDATE left it. The other way round, Postgres refuses
    # to update a row that a function it called has just changed.
    query!(
      "WITH uncounted AS (UPDATE pgmq.#{queue_table(name)} " <>
        "SET read_ct = GREATEST(read_ct - 1, 0) " <>
        "WHERE msg_id = $2::bigint#{same_message} RETURNING msg_id) " <>
        "SELECT 1 FROM uncounted, pgmq.set_vt($1, uncounted.msg_id, $3::integer)",
      params,
      :cached
    )

    :ok
  end

  @doc """
  Keeps a claimed message hidden for `vt_seconds` more, counted from now:
  what a running job's heartbeat does to its claim (the queue's `heartbeat`,
  see `PgQueue`). Unlike `set_vt/4` it is one `UPDATE` on the queue's table
  that reads nothing back, so it costs the same whatever the message's size.

  Takes `:enqueued_at` (see `delete/3`) and `:read_ct`: given the claim's
  `read_ct`, it touches the message only while nobody has claimed it since.
  Returns whether it touched it: `false` too when the queue was dropped.
  """
  @spec renew(queue(), integer(), pos_integer(), keyword()) :: boolean()
  def renew(queue, msg_id, vt_seconds, opts \\ []) do
    {same_claim, params} = same_claim(opts, [msg_id, to_int(vt_seconds)])

    %{num_rows: rows} =
      soft_query(
        "UPDATE pgmq.#{queue_table(queue)} " <>
          "SET vt = clock_timestamp() + $2::integer * interval '1 second' " <>
          "WHERE msg_id = $1#{same_claim}",
        params
      )

    rows == 1
  end

  @doc """
  Makes claimed messages visible again now, and takes back the `read_ct` each
  claim added, as `snooze/4` does: what a producer does for the jobs it stops
  as it shuts down, so another instance runs them at once, and the attempt
  they lost to the shutdown isn't counted. One `UPDATE` for them all.

  Each claim is `{msg_id, enqueued_at, read_ct}`, as the claimed job has
  them; `nil` for either of the last two matches any. A message that left the
  queue, or that someone claimed since (its `read_ct` moved on), is left
  alone. Returns how many messages it released, 0 when the queue was dropped.
  """
  @spec release(queue(), [{integer(), DateTime.t() | nil, non_neg_integer() | nil}]) ::
          non_neg_integer()
  def release(_queue, []), do: 0

  def release(queue, claims) when is_list(claims) do
    %{num_rows: rows} =
      soft_query(
        "UPDATE pgmq.#{queue_table(queue)} AS q " <>
          "SET vt = clock_timestamp(), read_ct = GREATEST(q.read_ct - 1, 0) " <>
          "FROM unnest($1::bigint[], $2::timestamptz[], $3::integer[]) " <>
          "AS c(msg_id, enqueued_at, read_ct) " <>
          "WHERE q.msg_id = c.msg_id " <>
          "AND (c.enqueued_at IS NULL OR q.enqueued_at = c.enqueued_at) " <>
          "AND (c.read_ct IS NULL OR q.read_ct = c.read_ct)",
        [
          Enum.map(claims, &elem(&1, 0)),
          Enum.map(claims, &elem(&1, 1)),
          Enum.map(claims, &elem(&1, 2))
        ]
      )

    rows
  end

  # Runs a pgmq function on message $2 of queue $1: on that `msg_id` alone, or,
  # given `:enqueued_at`, only when the message is also the one enqueued then.
  defp on_message(name, call, params, opts) do
    case Keyword.get(opts, :enqueued_at) do
      nil ->
        query!("SELECT " <> call, params, :cached)

      %DateTime{} = enqueued_at ->
        query!(
          "SELECT #{call} FROM pgmq.#{queue_table(name)} " <>
            "WHERE msg_id = $2::bigint AND enqueued_at = $#{length(params) + 1}",
          params ++ [enqueued_at],
          :cached
        )
    end
  end

  # The same check for a statement on the queue's or archive's table.
  defp same_message(opts, params) do
    case Keyword.get(opts, :enqueued_at) do
      nil -> {"", params}
      %DateTime{} = at -> {" AND enqueued_at = $#{length(params) + 1}", params ++ [at]}
    end
  end

  # The same check, narrowed to one claim of the message by its `read_ct`.
  defp same_claim(opts, params) do
    {same_message, params} = same_message(opts, params)

    case Keyword.get(opts, :read_ct) do
      nil -> {same_message, params}
      read_ct -> {same_message <> " AND read_ct = $#{length(params) + 1}", params ++ [read_ct]}
    end
  end

  @doc """
  Makes every not-yet-visible message on `queue` (scheduled, snoozed, or waiting
  out a retry backoff) visible right now, without touching `read_ct`. Returns
  the number of messages woken. Used by `PgQueue.drain_queue/2` (`:with_scheduled`)
  to run gated/scheduled jobs synchronously in tests.
  """
  @spec make_all_visible(queue()) :: non_neg_integer()
  def make_all_visible(queue) do
    sql =
      "UPDATE pgmq.#{queue_table(queue)} SET vt = clock_timestamp() WHERE vt > clock_timestamp()"

    soft_query(sql).num_rows
  end

  # ── Insert notifications (LISTEN/NOTIFY) ──

  @doc """
  Enables pgmq's insert notifications on `queue` (creating it if needed): an
  `AFTER INSERT` trigger fires `pg_notify` on `notify_channel/1`, throttled to
  at most one notification per `throttle_ms` (by default the configured
  `notify_throttle_ms`). Wraps `pgmq.enable_notify_insert`. Idempotent: a queue
  that already has the trigger with this throttle is left untouched, since
  replacing the trigger locks the queue's table against every reader and
  writer, and this runs on queues in use (on every instance, for every queue
  it covers). With `create: false` a missing queue is left alone and the
  result is `:absent`.
  """
  @spec enable_notify(queue(), non_neg_integer(), keyword()) :: :ok | :absent
  def enable_notify(queue, throttle_ms \\ Config.fetch!(:notify_throttle_ms), opts \\ []) do
    name = to_string(queue)

    with :ok <- ensure_exists(name, opts) do
      if not notify_enabled?(name, throttle_ms) do
        query!("SELECT pgmq.enable_notify_insert($1, $2::integer)", [name, throttle_ms])
      end

      :ok
    end
  end

  @doc """
  The queues among `queues` that exist but whose inserts notify nobody: the
  insert trigger or its throttle row is missing. The throttle rows live in an
  unlogged table, which a database crash or a failover empties, and a queue
  created again has a new table without the trigger. One query for them all,
  for `PgQueue.Notifier`'s periodic check.
  """
  @spec notify_disabled([queue()]) :: [String.t()]
  def notify_disabled([]), do: []

  def notify_disabled(queues) do
    names = Enum.map(queues, &safe_name!/1)

    sql =
      "SELECT q FROM unnest($1::text[]) AS q " <>
        "WHERE to_regclass('pgmq.q_' || q) IS NOT NULL AND NOT (" <>
        "EXISTS (SELECT 1 FROM pg_trigger WHERE tgrelid = to_regclass('pgmq.q_' || q) " <>
        "AND tgname = 'trigger_notify_queue_insert_listeners') " <>
        "AND EXISTS (SELECT 1 FROM pgmq.notify_insert_throttle t WHERE t.queue_name = q))"

    %{rows: rows} = query!(sql, [names])
    Enum.map(rows, fn [name] -> name end)
  end

  # The insert trigger and its throttle row, both: the trigger notifies only
  # through the row, which lives in an unlogged table.
  defp notify_enabled?(name, throttle_ms) do
    sql =
      "SELECT EXISTS (SELECT 1 FROM pg_trigger WHERE tgrelid = to_regclass($1::text) " <>
        "AND tgname = 'trigger_notify_queue_insert_listeners') " <>
        "AND EXISTS (SELECT 1 FROM pgmq.notify_insert_throttle " <>
        "WHERE queue_name = $2 AND throttle_interval_ms = $3::integer)"

    %{rows: [[enabled?]]} = query!(sql, ["pgmq." <> queue_table(name), name, throttle_ms])
    enabled?
  end

  @doc """
  The NOTIFY channel pgmq uses for inserts on `queue` — also poked by
  `notify/1` for non-insert wake-ups (e.g. an extension making a suspended job
  visible), so listeners need exactly one channel per queue.
  """
  @spec notify_channel(queue()) :: String.t()
  def notify_channel(queue), do: "pgmq.#{queue_table(queue)}.INSERT"

  @doc """
  Nudges any listener on `queue`'s notify channel to check the queue now.
  Fires on transaction commit; a no-op cost when nothing is listening.
  """
  @spec notify(queue()) :: :ok
  def notify(queue) do
    query!("SELECT pg_notify($1, '')", [notify_channel(queue)])
    :ok
  end

  @doc "Deletes every message on `queue`, returning the count removed. Wraps `pgmq.purge_queue`."
  @spec purge(queue()) :: non_neg_integer()
  def purge(queue) do
    case soft_query("SELECT pgmq.purge_queue($1)", [to_string(queue)]).rows do
      [[count]] -> count
      [] -> 0
    end
  end

  @doc """
  Depth and age metrics for `queue`: `queue_length`, the age (seconds) of the
  oldest/newest message, and the all-time `total_messages`. Wraps `pgmq.metrics`.
  """
  @spec metrics(queue()) :: %{
          queue_length: non_neg_integer(),
          oldest_msg_age_sec: non_neg_integer(),
          newest_msg_age_sec: non_neg_integer(),
          total_messages: non_neg_integer()
        }
  def metrics(queue) do
    sql =
      "SELECT queue_length, oldest_msg_age_sec, newest_msg_age_sec, total_messages FROM pgmq.metrics($1)"

    case soft_query(sql, [to_string(queue)]).rows do
      [[length, oldest, newest, total]] ->
        %{
          queue_length: length,
          oldest_msg_age_sec: oldest || 0,
          newest_msg_age_sec: newest || 0,
          total_messages: total
        }

      [] ->
        %{queue_length: 0, oldest_msg_age_sec: 0, newest_msg_age_sec: 0, total_messages: 0}
    end
  end

  # ── Introspection (reads pgmq's per-queue tables; pgmq has no function for these) ──

  @doc "Every message currently on `queue` (visible or not), oldest first by `msg_id`."
  @spec list(queue()) :: [message()]
  def list(queue) do
    messages("SELECT #{@message_columns} FROM pgmq.#{queue_table(queue)} ORDER BY msg_id")
  end

  @doc """
  Archived (terminal) messages on `queue`, most-recently-archived first. A job
  that ran with `ack: :delete` never appears here.
  """
  @spec archived(queue()) :: [map()]
  def archived(queue) do
    archived_messages(
      "SELECT #{@archive_columns} FROM pgmq.#{archive_table(queue)} " <>
        "ORDER BY archived_at DESC, msg_id DESC"
    )
  end

  @doc """
  Queued messages on `queue` whose JSON contains `match` (jsonb `@>` containment,
  so nested fragments like `%{"meta" => %{"workflow_id" => id}}` work), FIFO by
  `msg_id`. Powers the `PgQueue.Chain` predecessor gate.

  ## Options
    * `:before` - only messages with `msg_id` lower than this
  """
  @spec queued_matching(queue(), map(), keyword()) :: [message()]
  def queued_matching(queue, match, opts \\ []) when is_map(match) do
    {before_sql, params} = before_filter(Keyword.get(opts, :before), [match])

    messages(
      "SELECT #{@message_columns} FROM pgmq.#{queue_table(queue)} " <>
        "WHERE message @> $1::jsonb#{before_sql} ORDER BY msg_id",
      params
    )
  end

  @doc """
  Archived messages on `queue` whose JSON contains `match` (jsonb `@>`
  containment), FIFO by `msg_id`, with the terminal status/metadata popped out
  as in `archived/1`.

  ## Options
    * `:before` - only messages with `msg_id` lower than this
    * `:status` - only messages archived with one of these statuses
  """
  @spec archived_matching(queue(), map(), keyword()) :: [map()]
  def archived_matching(queue, match, opts \\ []) when is_map(match) do
    {before_sql, params} = before_filter(Keyword.get(opts, :before), [match])

    {status_sql, params} =
      case Keyword.get(opts, :status) do
        nil ->
          {"", params}

        statuses ->
          {" AND message ->> '#{@status_key}' = ANY($#{length(params) + 1})",
           params ++ [List.wrap(statuses)]}
      end

    archived_messages(
      "SELECT #{@archive_columns} FROM pgmq.#{archive_table(queue)} " <>
        "WHERE message @> $1::jsonb#{before_sql}#{status_sql} ORDER BY msg_id",
      params
    )
  end

  defp before_filter(nil, params), do: {"", params}

  defp before_filter(msg_id, params) when is_integer(msg_id),
    do: {" AND msg_id < $#{length(params) + 1}", params ++ [msg_id]}

  @doc """
  Moves an archived message back onto the queue as a fresh, immediately-visible
  message carrying `message` as its payload, preserving the archived row's
  `read_ct`, `enqueued_at` and `headers` (so retry accounting and FIFO grouping
  survive the round-trip). Returns `{:ok, new_msg_id}`, or `:error` when
  `msg_id` is not in the archive — e.g. to retry a discarded job.

  A unique job takes its key back with it: while another job with that key
  is queued, the insert breaks the queue's unique index and raises.
  """
  @spec requeue_archived(queue(), integer(), map()) :: {:ok, integer()} | :error
  def requeue_archived(queue, msg_id, message) when is_map(message) do
    sql =
      "WITH moved AS (DELETE FROM pgmq.#{archive_table(queue)} WHERE msg_id = $1 " <>
        "RETURNING read_ct, enqueued_at, headers) " <>
        "INSERT INTO pgmq.#{queue_table(queue)} (read_ct, enqueued_at, vt, message, headers) " <>
        "SELECT read_ct, enqueued_at, clock_timestamp(), $2::jsonb, headers FROM moved " <>
        "RETURNING msg_id"

    case query!(sql, [msg_id, message]) do
      %{rows: [[new_msg_id]]} -> {:ok, new_msg_id}
      %{rows: []} -> :error
    end
  end

  @doc "Deletes archived rows on `queue` older than `max_age_seconds`. Returns the count removed."
  @spec prune_archive(queue(), number()) :: non_neg_integer()
  def prune_archive(queue, max_age_seconds) do
    sql =
      "DELETE FROM pgmq.#{archive_table(queue)} " <>
        "WHERE archived_at < clock_timestamp() - (interval '1 second' * $1)"

    soft_query(sql, [max_age_seconds * 1.0]).num_rows
  end

  # ── Row decoding ──

  defp messages(sql, params \\ [], cache \\ nil),
    do: Enum.map(soft_query(sql, params, cache).rows, &row_to_message/1)

  defp archived_messages(sql, params \\ []),
    do: Enum.map(soft_query(sql, params).rows, &row_to_archived/1)

  defp row_to_message([msg_id, read_ct, enqueued_at, vt, message, headers]) do
    %{
      msg_id: msg_id,
      read_ct: read_ct,
      enqueued_at: enqueued_at,
      vt: vt,
      message: message,
      headers: headers
    }
  end

  defp row_to_archived([msg_id, read_ct, message, archived_at]) do
    {status, metadata, payload} = pop_status(message)

    %{
      msg_id: msg_id,
      read_ct: read_ct,
      status: status,
      metadata: metadata,
      message: payload,
      archived_at: archived_at
    }
  end

  defp pop_status(message) when is_map(message) do
    status = Map.get(message, @status_key)
    metadata = Map.get(message, @metadata_key, %{})
    {status, metadata, Map.drop(message, [@status_key, @metadata_key])}
  end

  # ── Helpers ──

  defp query!(sql, params, cache \\ nil), do: repo().query!(sql, params, opts(sql, cache))

  # A hot statement (`:cached`) is prepared once per connection, under a name
  # taken from its text, and runs in one round trip from then on: an unnamed
  # one takes two, a Parse/Describe and then a Bind/Execute. Off with
  # `prepared_statements: false`, as behind a pooler in transaction mode,
  # which can't keep a connection's prepared statements.
  defp opts(sql, :cached) do
    if Config.fetch!(:prepared_statements),
      do: [cache_statement: "pgqueue_" <> Base.encode16(:erlang.md5(sql), case: :lower)],
      else: []
  end

  defp opts(_sql, nil), do: []

  # Runs `fun` in the caller's transaction, or in one of its own, with `opts`.
  defp transaction(fun, opts \\ []) do
    repo = repo()

    if repo.in_transaction?() do
      fun.()
    else
      {:ok, result} = repo.transact(fn -> {:ok, fun.()} end, opts)
      result
    end
  end

  # What a query finds on a queue that is not there: no rows, nothing touched.
  @absent %{rows: [], num_rows: 0}

  # Runs a query, treating "the queue's table doesn't exist yet" (a queue not
  # yet provisioned by `PgQueue.Initializer`) — or pgmq not being installed at
  # all — as an empty result rather than an error.
  defp soft_query(sql, params \\ [], cache \\ nil) do
    case repo().query(sql, params, opts(sql, cache)) do
      {:ok, result} ->
        result

      {:error, %Postgrex.Error{postgres: %{code: code}}}
      when code in [:undefined_table, :undefined_function] ->
        @absent

      {:error, error} ->
        raise error
    end
  end

  # The configured repo, memoized in `:persistent_term`. It is set once at boot
  # and never changes at runtime, so caching it turns the per-query lookup into
  # a constant-time read instead of an Application-env + keyword traversal on
  # every `query!/2`. The one-time write on first use is the only mutation.
  defp repo do
    with nil <- :persistent_term.get({__MODULE__, :repo}, nil) do
      tap(Config.repo(), &:persistent_term.put({__MODULE__, :repo}, &1))
    end
  end

  @doc """
  The name of `queue`'s message table in the `pgmq` schema (`q_<name>`), for
  extensions composing their own queries against it. The queue name is
  validated, since it is interpolated into an identifier.
  """
  @spec queue_table(queue()) :: String.t()
  def queue_table(queue), do: "q_" <> safe_name!(queue)

  @doc "The name of `queue`'s archive table in the `pgmq` schema (`a_<name>`); see `queue_table/1`."
  @spec archive_table(queue()) :: String.t()
  def archive_table(queue), do: "a_" <> safe_name!(queue)

  @doc """
  Whether pgqueue can use `queue` as a name: a lowercase letter, then lowercase
  letters, digits and `_`, 47 characters at most (pgmq's own limit, which
  also keeps the queue's notify channel within Postgres's 63 bytes). The
  `queues:` config and jobs refuse other names (see "Queue names" in
  `PgQueue`), `PgQueue.Discovery` skips them, and the functions here reject
  them wherever a name becomes part of an identifier.
  """
  @spec valid_name?(queue()) :: boolean()
  def valid_name?(queue), do: String.match?(to_string(queue), ~r/\A[a-z][a-z0-9_]{0,46}\z/)

  defp safe_name!(queue) do
    name = to_string(queue)

    if valid_name?(name) do
      name
    else
      raise ArgumentError, "invalid pgmq queue name: #{inspect(name)}"
    end
  end

  defp to_int(seconds) when is_integer(seconds), do: seconds
  defp to_int(seconds) when is_float(seconds), do: trunc(seconds)
end

defmodule PgQueue.Web.Jobs do
  @moduledoc """
  Reads and acts on the jobs of every queue, for the dashboard.

  pgqueue keeps no jobs table: a job is a pgmq message, waiting or in flight
  in its queue's table `pgmq.q_<queue>`, or finished in its archive
  `pgmq.a_<queue>` (unless it completed under `ack: :delete` or `ack: :ignore`,
  which leave nothing).
  This module reads those tables directly, as pgmq has no function for
  browsing them, and names each job's state the way Oban does:

    * `available` - visible, waiting for a producer (`vt` has passed);
    * `scheduled` - not yet visible and never claimed, or snoozed;
    * `executing` - claimed, with no outcome recorded for this claim;
    * `retryable` - claimed, failed, and waiting out its backoff;
    * `completed`, `cancelled`, `discarded` - archived with that status.

  A claimed message that is not visible is either running or waiting for its
  retry: pgmq cannot tell them apart. The `worker_logs` table can — every
  failed or snoozed attempt writes a row there after `perform/1` returns — so
  a claim followed by a failure row is `retryable`, by a snooze row
  `scheduled`, and by none `executing`. With `db_worker_logs: false` there are
  no rows, and every claimed job that is not visible counts as `executing`.
  So does a job whose task was killed (its claim waits out the visibility
  timeout), until the message is visible again and shows as `available`.
  """

  alias PgQueue.Config
  alias PgQueue.Pgmq

  # The reserved keys `PgQueue.Pgmq.archive/5` stamps the outcome under,
  # inside the archived message (pgmq's archive table has no columns for it).
  # test/pg_queue_web/jobs_test.exs fails should pgqueue rename them.
  @status_key "__pgqueue_status"
  @meta_key "__pgqueue_meta"

  @live_states ~w(available scheduled executing retryable)
  @statement_timeout "15s"
  @archived_states ~w(completed cancelled discarded)

  @doc "Every state, in the order the dashboard lists them."
  @spec states() :: [String.t()]
  def states, do: @live_states ++ @archived_states

  @doc """
  Whether a job in `state` is finished (archived). An archived message with
  no outcome stamped on it (archived by something other than the engine) is
  in state `"archived"`: `get/2` finds it, the state lists do not.
  """
  @spec archived?(String.t()) :: boolean()
  def archived?(state), do: state not in @live_states

  @typedoc """
  A job as the dashboard shows it. `worker` is the module name without
  `Elixir.`; `attempt` is pgmq's `read_ct` (the claims so far);
  `attempted_at` is the latest claim (`last_read_at`); `scheduled_at` is when
  a waiting job becomes visible (`vt`; `nil` once archived); `finished_at` is
  when it was archived; `outcome` is the meta the engine archived it with
  (`reason`, `attempts`); `group` is its `PgQueue.Chain` partition.
  """
  @type job :: %{
          queue: String.t(),
          id: integer(),
          state: String.t(),
          worker: String.t(),
          args: map(),
          meta: map(),
          max_attempts: pos_integer() | nil,
          attempt: non_neg_integer(),
          ack: String.t(),
          enqueued_at: DateTime.t(),
          attempted_at: DateTime.t() | nil,
          scheduled_at: DateTime.t() | nil,
          finished_at: DateTime.t() | nil,
          outcome: map(),
          group: String.t() | nil
        }

  # ── Queues ──

  @doc "The names of every queue in the database, sorted."
  @spec queues() :: [String.t()]
  def queues do
    Pgmq.list_queues() |> Enum.filter(&Pgmq.valid_name?/1) |> Enum.sort()
  end

  # ── Listing ──

  @doc """
  The jobs in `state`, on `queue` (`nil` for every queue), that match
  `search` (see `parse_search/1`), at most `limit` of them. Waiting jobs come
  in the order they will run, running ones longest first, finished ones most
  recent first.
  """
  @spec list(String.t(), String.t() | nil, String.t(), pos_integer()) :: [job()]
  def list(state, queue, search \\ "", limit \\ 20)
      when state in @live_states or state in @archived_states do
    filters = parse_search(search)

    case target_queues(queue, filters) do
      [] ->
        []

      queues ->
        transact(fn ->
          logs? = worker_logs?()
          {where, params} = search_sql(filters)
          order = order_sql(state)

          branches =
            Enum.map_join(queues, " UNION ALL ", fn queue ->
              "(#{branch_sql(state, queue, logs?)}#{where} ORDER BY #{order} LIMIT #{limit})"
            end)

          "SELECT * FROM (#{branches}) m ORDER BY #{order} LIMIT #{limit}"
          |> query(params)
          |> Enum.map(&to_job(&1, state))
        end)
    end
  end

  @doc """
  The number of jobs in each state, per queue:
  `%{queue => %{state => count}}`, with every state present. A queue that
  is not in the database (configured, but not created yet) counts zero.
  """
  @spec counts([String.t()]) :: %{String.t() => %{String.t() => non_neg_integer()}}
  def counts(queues \\ queues()) do
    queues = Enum.filter(queues, &Pgmq.valid_name?/1)
    empty = Map.new(states(), &{&1, 0})
    base = Map.new(queues, &{&1, empty})

    # One missing table would fail the whole statement, every queue with it.
    in_database = MapSet.new(queues())

    case Enum.filter(queues, &MapSet.member?(in_database, &1)) do
      [] -> base
      existing -> transact(fn -> count_states(existing, base) end)
    end
  end

  defp count_states(queues, base) do
    logs? = worker_logs?()

    # One state per message, each looked up once.
    live =
      Enum.map_join(queues, " UNION ALL ", fn queue ->
        "SELECT '#{queue}', " <>
          Enum.map_join(@live_states, ", ", &"count(*) FILTER (WHERE s.state = '#{&1}')") <>
          " FROM (SELECT #{state_case(queue, logs?)} AS state " <>
          "FROM pgmq.#{Pgmq.queue_table(queue)} m) s"
      end)

    archived =
      Enum.map_join(queues, " UNION ALL ", fn queue ->
        "SELECT '#{queue}', m.message ->> '#{@status_key}', count(*) " <>
          "FROM pgmq.#{Pgmq.archive_table(queue)} m GROUP BY 2"
      end)

    base =
      Enum.reduce(query(live, []), base, fn [queue, available, scheduled, executing, retryable],
                                            acc ->
        Map.update!(
          acc,
          queue,
          &%{
            &1
            | "available" => available,
              "scheduled" => scheduled,
              "executing" => executing,
              "retryable" => retryable
          }
        )
      end)

    Enum.reduce(query(archived, []), base, fn
      [queue, status, count], acc when status in @archived_states ->
        put_in(acc, [queue, status], count)

      _unknown_status, acc ->
        acc
    end)
  end

  @doc "Sums `counts/1` over its queues: `%{state => count}`."
  @spec totals(%{String.t() => %{String.t() => non_neg_integer()}}) :: %{
          String.t() => non_neg_integer()
        }
  def totals(counts) do
    Enum.reduce(counts, Map.new(states(), &{&1, 0}), fn {_queue, by_state}, acc ->
      Map.merge(acc, by_state, fn _state, a, b -> a + b end)
    end)
  end

  # ── One job ──

  @doc "The job `id` of `queue`, waiting, running or archived; `nil` when it is gone."
  @spec get(String.t(), integer()) :: job() | nil
  def get(queue, id) when is_integer(id) do
    if queue in queues(), do: transact(fn -> get_job(queue, id) end)
  end

  defp get_job(queue, id) do
    logs? = worker_logs?()

    live =
      "SELECT '#{queue}' AS queue, #{columns("NULL::timestamptz")}, #{state_case(queue, logs?)} " <>
        "FROM pgmq.#{Pgmq.queue_table(queue)} m WHERE m.msg_id = $1"

    archived =
      "SELECT '#{queue}' AS queue, #{columns("m.archived_at")}, m.message ->> '#{@status_key}' " <>
        "FROM pgmq.#{Pgmq.archive_table(queue)} m WHERE m.msg_id = $1"

    case query("#{live} UNION ALL #{archived} LIMIT 1", [id]) do
      [row] -> to_job(Enum.drop(row, -1), known_state(List.last(row)))
      [] -> nil
    end
  end

  defp known_state(state) when state in @live_states or state in @archived_states, do: state
  defp known_state(_unstamped), do: "archived"

  @doc """
  The attempts of `job` that `worker_logs` recorded: every failure, snooze or
  raise, oldest first, as `%{attempt, result_kind, error_kind, inserted_at}`.
  `[]` when the table is not there.
  """
  @spec attempts(job()) :: [map()]
  def attempts(%{queue: queue, id: id, enqueued_at: enqueued_at, worker: worker}) do
    transact(fn -> attempts(queue, id, enqueued_at, worker) end)
  end

  defp attempts(queue, id, enqueued_at, worker) do
    if worker_logs?() do
      ("SELECT attempt, result_kind, error_kind, inserted_at FROM worker_logs " <>
         "WHERE queue = $1 AND msg_id = $2 AND worker IN ($3, $4) AND inserted_at >= $5 " <>
         "ORDER BY inserted_at, id")
      |> query([queue, id, worker, "Elixir." <> worker, enqueued_at])
      |> Enum.map(fn [attempt, result_kind, error_kind, inserted_at] ->
        %{
          attempt: attempt,
          result_kind: result_kind,
          error_kind: error_kind,
          inserted_at: inserted_at
        }
      end)
    else
      []
    end
  end

  # ── Actions ──

  @doc """
  Which actions apply to a job in `state`:

    * `:run_now` - make a scheduled or retryable job visible now;
    * `:retry` - put a finished job back on its queue, as available, with
      one more attempt when it had used them all (as `Oban.retry_job/2`);
    * `:cancel` - archive a job that has not finished as `cancelled`;
    * `:delete` - remove the job, from its queue or its archive.
  """
  @spec actions(String.t()) :: [:run_now | :retry | :cancel | :delete]
  def actions(state) when state in ~w(scheduled retryable), do: [:run_now, :cancel, :delete]
  def actions(state) when state in ~w(available executing), do: [:cancel, :delete]
  def actions(_archived), do: [:retry, :delete]

  @doc """
  Applies `action` to `job` (as `get/2` or `list/4` returned it). Every
  action touches only the message enqueued at the job's `enqueued_at`, and
  only while it is still in a state the action applies to, so a job that
  moved on since the page was drawn is left alone: `{:error, :changed}`.

  Cancelling an `executing` job archives it while its run goes on: the run
  is not stopped, and its own outcome is then ignored (the archive already
  holds the job, and the first outcome stamped wins).
  """
  @spec apply_action(:run_now | :retry | :cancel | :delete, job()) ::
          :ok | {:error, :changed | :not_allowed}
  def apply_action(action, %{state: state} = job) do
    if action in actions(state), do: run(action, job), else: {:error, :not_allowed}
  end

  # Only while it waits, scheduled or retryable: not visible yet, and not
  # running (never claimed, or an outcome recorded since its claim).
  defp run(:run_now, %{queue: queue} = job) do
    transact(fn ->
      kind = last_kind_sql(queue, worker_logs?())

      execute(
        "UPDATE pgmq.#{Pgmq.queue_table(queue)} m SET vt = clock_timestamp() " <>
          "WHERE m.msg_id = $1 AND m.enqueued_at = $2 " <>
          "AND m.vt > clock_timestamp() AND (m.read_ct = 0 OR #{kind} IS NOT NULL)",
        [job.id, job.enqueued_at]
      )
    end)
    |> changed(fn -> wake(queue) end)
  end

  defp run(:cancel, %{queue: queue} = job) do
    meta = %{"reason" => "cancelled from the dashboard"}

    if Pgmq.archive(queue, job.id, "cancelled", meta, enqueued_at: job.enqueued_at),
      do: :ok,
      else: {:error, :changed}
  end

  defp run(:delete, %{queue: queue, state: state} = job) when state in @live_states do
    if Pgmq.delete(queue, job.id, enqueued_at: job.enqueued_at),
      do: :ok,
      else: {:error, :changed}
  end

  defp run(:delete, %{queue: queue} = job) do
    transact(fn ->
      execute(
        "DELETE FROM pgmq.#{Pgmq.archive_table(queue)} WHERE msg_id = $1 AND enqueued_at = $2",
        [job.id, job.enqueued_at]
      )
    end)
    |> changed(fn -> :ok end)
  end

  # Back on the queue with its read_ct, so the attempt count goes on from
  # where it stopped; a job that used every attempt gets one more, like
  # `Oban.retry_job/2`. The archived message is what goes back, without the
  # outcome stamped on it.
  defp run(:retry, %{queue: queue, max_attempts: max} = job) do
    sql =
      "SELECT m.message FROM pgmq.#{Pgmq.archive_table(queue)} m " <>
        "WHERE m.msg_id = $1 AND m.enqueued_at = $2"

    case transact(fn -> query(sql, [job.id, job.enqueued_at]) end) do
      [[message]] ->
        payload =
          message
          |> Map.drop([@status_key, @meta_key])
          |> then(fn payload ->
            if is_integer(max) and job.attempt >= max,
              do: Map.put(payload, "max_attempts", job.attempt + 1),
              else: payload
          end)

        case Pgmq.requeue_archived(queue, job.id, payload) do
          {:ok, _new_id} -> wake(queue)
          :error -> {:error, :changed}
        end

      [] ->
        {:error, :changed}
    end
  end

  # A message made visible by an UPDATE fires no insert trigger: nudge the
  # queue's producers, the way an insert would (a no-op without `notify`).
  defp wake(queue) do
    Pgmq.notify(queue)
    :ok
  end

  defp changed(%{num_rows: 0}, _then), do: {:error, :changed}
  defp changed(%{num_rows: _}, then), do: then.()

  # ── Search ──

  @doc """
  Parses the search box. Terms are separated by spaces, and all must match:

    * `worker:Name` - the worker's name contains `Name`;
    * `queue:name` - the job is on queue `name`;
    * `id:123` - the job's id;
    * `args.key:value` or `meta.key:value` - that field (nested keys joined by
      dots) equals `value`, compared as text;
    * anything else - the job's JSON contains it, ignoring case.
  """
  @spec parse_search(String.t() | nil) :: map()
  def parse_search(search) do
    (search || "")
    |> String.split(~r/\s+/, trim: true)
    |> Enum.reduce(%{worker: [], queue: nil, ids: [], fields: [], text: []}, fn term, acc ->
      case String.split(term, ":", parts: 2) do
        ["worker", value] when value != "" -> %{acc | worker: [value | acc.worker]}
        ["queue", value] when value != "" -> %{acc | queue: value}
        ["id", value] -> id_term(acc, value, term)
        [<<"args.", path::binary>>, value] when path != "" -> field_term(acc, "args", path, value)
        [<<"meta.", path::binary>>, value] when path != "" -> field_term(acc, "meta", path, value)
        _other -> %{acc | text: [term | acc.text]}
      end
    end)
  end

  defp id_term(acc, value, term) do
    case Integer.parse(value) do
      {id, ""} -> %{acc | ids: [id | acc.ids]}
      _not_an_id -> %{acc | text: [term | acc.text]}
    end
  end

  defp field_term(acc, root, path, value),
    do: %{acc | fields: [{[root | String.split(path, ".")], value} | acc.fields]}

  defp target_queues(queue, filters) do
    all = queues()

    [queue, filters.queue]
    |> Enum.reject(&is_nil/1)
    |> Enum.reduce(all, fn wanted, acc -> Enum.filter(acc, &(&1 == wanted)) end)
  end

  defp search_sql(filters) do
    {clauses, params} =
      {[], []}
      |> add_clauses(filters.worker, fn value, n ->
        {"regexp_replace(m.message ->> 'worker', '^Elixir\\.', '') ILIKE $#{n}", like(value)}
      end)
      |> add_clauses(filters.ids, fn id, n -> {"m.msg_id = $#{n}", id} end)
      |> add_clauses(filters.fields, fn {path, value}, n ->
        {"m.message #>> $#{n} = $#{n + 1}", [path, value]}
      end)
      |> add_clauses(filters.text, fn value, n -> {"m.message::text ILIKE $#{n}", like(value)} end)

    case clauses do
      [] -> {"", params}
      clauses -> {" AND " <> Enum.join(clauses, " AND "), params}
    end
  end

  defp add_clauses(acc, values, fun) do
    Enum.reduce(values, acc, fn value, {clauses, params} ->
      case fun.(value, length(params) + 1) do
        {clause, [_, _] = two} -> {[clause | clauses], params ++ two}
        {clause, one} -> {[clause | clauses], params ++ [one]}
      end
    end)
  end

  defp like(value) do
    "%" <> String.replace(value, ~r/([\\%_])/, "\\\\\\1") <> "%"
  end

  # ── SQL ──

  # One queue's jobs in `state`, as a SELECT whose WHERE a search can extend.
  defp branch_sql(state, queue, _logs?) when state in @archived_states do
    "SELECT '#{queue}' AS queue, #{columns("m.archived_at")} " <>
      "FROM pgmq.#{Pgmq.archive_table(queue)} m WHERE m.message ->> '#{@status_key}' = '#{state}'"
  end

  defp branch_sql(state, queue, logs?) do
    "SELECT '#{queue}' AS queue, #{columns("NULL::timestamptz")} " <>
      "FROM pgmq.#{Pgmq.queue_table(queue)} m WHERE #{predicate(state, last_kind_sql(queue, logs?))}"
  end

  defp columns(archived_at),
    do:
      "m.msg_id, m.read_ct, m.enqueued_at, m.last_read_at, m.vt, #{archived_at} AS archived_at, " <>
        "m.message, m.headers"

  defp order_sql("available"), do: "enqueued_at, msg_id"
  defp order_sql(state) when state in ~w(scheduled retryable), do: "vt, msg_id"
  defp order_sql("executing"), do: "last_read_at, msg_id"
  defp order_sql(_archived), do: "archived_at DESC, msg_id DESC"

  # Which live state a message of the queue table `m` is in. `kind` is the
  # SQL for the result kind of the outcome recorded since its latest claim
  # (NULL when none): see the moduledoc.
  defp predicate("available", _kind), do: "m.vt <= clock_timestamp()"

  defp predicate("scheduled", kind),
    do: "(m.vt > clock_timestamp() AND (m.read_ct = 0 OR #{kind} = 'snooze'))"

  defp predicate("executing", kind),
    do: "(m.vt > clock_timestamp() AND m.read_ct > 0 AND #{kind} IS NULL)"

  defp predicate("retryable", kind),
    do: "(m.vt > clock_timestamp() AND m.read_ct > 0 AND #{kind} <> 'snooze')"

  defp state_case(queue, logs?) do
    claimed =
      last_kind_sql(
        queue,
        logs?,
        "CASE w.result_kind WHEN 'snooze' THEN 'scheduled' ELSE 'retryable' END"
      )

    "CASE WHEN m.vt <= clock_timestamp() THEN 'available' WHEN m.read_ct = 0 THEN 'scheduled' " <>
      "ELSE COALESCE(#{claimed}, 'executing') END"
  end

  # The kind of the latest worker_logs row written for this message since
  # its latest claim. worker_logs names a worker `MyApp.Worker`, the message
  # `Elixir.MyApp.Worker` (or keeps a name with no module as it is), and its
  # index is (worker, inserted_at).
  defp last_kind_sql(queue, logs?, select \\ "w.result_kind")

  defp last_kind_sql(queue, true, select) do
    "(SELECT #{select} FROM worker_logs w WHERE w.queue = '#{queue}' AND w.msg_id = m.msg_id " <>
      "AND w.worker IN (m.message ->> 'worker', regexp_replace(m.message ->> 'worker', '^Elixir\\.', '')) " <>
      "AND w.inserted_at >= m.last_read_at ORDER BY w.inserted_at DESC LIMIT 1)"
  end

  defp last_kind_sql(_queue, false, _select), do: "NULL::text"

  defp worker_logs? do
    match?([[true]], query("SELECT to_regclass('worker_logs') IS NOT NULL", []))
  end

  # ── Rows ──

  defp to_job(
         [queue, id, read_ct, enqueued_at, last_read_at, vt, archived_at, message, headers],
         state
       ) do
    message = message || %{}
    outcome = Map.get(message, @meta_key, %{})

    %{
      queue: queue,
      id: id,
      state: state,
      worker: worker_name(message["worker"]),
      args: message["args"] || %{},
      meta: message["meta"] || %{},
      max_attempts: message["max_attempts"],
      attempt: read_ct,
      ack: message["ack"] || "archive",
      enqueued_at: enqueued_at,
      attempted_at: last_read_at,
      scheduled_at: if(archived_at, do: nil, else: vt),
      finished_at: archived_at,
      outcome: if(is_map(outcome), do: outcome, else: %{}),
      group: (headers || %{})["x-pgmq-group"]
    }
  end

  defp worker_name("Elixir." <> name), do: name
  defp worker_name(name) when is_binary(name), do: name
  defp worker_name(_missing), do: "(unknown)"

  # The dashboard's statements run in a transaction of their own that turns
  # off JIT compilation: the planner prices the worker_logs lookup (an index
  # probe per partition, per claimed message) high enough to JIT-compile the
  # statement, which then takes far longer than running it does. The
  # statement timeout keeps a slow dashboard query from holding the database.
  defp transact(fun) do
    repo = Config.repo()

    {:ok, result} =
      repo.transact(fn ->
        repo.query!(
          "SELECT set_config('jit', 'off', true), set_config('statement_timeout', $1, true)",
          [@statement_timeout]
        )

        {:ok, fun.()}
      end)

    result
  end

  # A queue dropped between listing the queues and reading them has no
  # tables any more: it reads as empty, until the next refresh drops it. The
  # savepoint keeps that error from aborting the transaction around it.
  defp query(sql, params) do
    case Config.repo().query(sql, params, mode: :savepoint) do
      {:ok, %{rows: rows}} -> rows
      {:error, %Postgrex.Error{postgres: %{code: :undefined_table}}} -> []
      {:error, error} -> raise error
    end
  end

  defp execute(sql, params) do
    case Config.repo().query(sql, params, mode: :savepoint) do
      {:ok, result} -> result
      {:error, %Postgrex.Error{postgres: %{code: :undefined_table}}} -> %{num_rows: 0}
      {:error, error} -> raise error
    end
  end
end

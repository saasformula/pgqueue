defmodule PgQueue.Cron do
  @moduledoc """
  Enqueues jobs on a schedule, like `Oban.Plugins.Cron`. List the entries
  under `crontab:` and `PgQueue.child_specs/0` starts the scheduler:

      config :pgqueue, PgQueue,
        repo: MyApp.Repo,
        queues: [default: 10, maintenance: 1],
        crontab: [
          {"* * * * *", MyApp.MinuteWorker},
          {"0 * * * *", MyApp.HourlyWorker, args: %{report: "usage"}},
          {"0 3 * * MON-FRI", MyApp.NightlyWorker, queue: :maintenance, max_attempts: 1},
          {"@daily", MyApp.DailyWorker}
        ],
        timezone: "America/Sao_Paulo"

  An entry is `{expression, worker}` or `{expression, worker, opts}`: a cron
  expression (see `PgQueue.Cron.Expression` for the syntax) and a
  `PgQueue.Worker`. `opts` takes `:args` (a map, default `%{}`) plus the
  `new/2` options `:queue`, `:max_attempts`, `:metadata` and `:ack`, which
  shape its jobs. Each job carries `cron: true` and `cron_expr: expression` in
  its metadata.

  `timezone` (default `"Etc/UTC"`) is the zone the expressions are read in.
  Any other zone needs a time zone database (`config :elixir,
  :time_zone_database, ...`, from a library such as `tz` or `tzdata`).

  ## Once per minute, on any number of nodes

  Every node runs the scheduler. At the start of each minute, for every
  entry due then, it claims the minute in the `cron_enqueuing` table (one row per
  entry name) and, in the same transaction, enqueues the entry's job. The
  first scheduler to claim a minute enqueues it; the others wait on the row
  and, once that commits, find the minute taken and enqueue nothing. A failed
  enqueue rolls the claim back with it, so another node can still take the
  minute. Nodes whose clocks differ by a few seconds still agree. A minute
  when no node runs (a deploy, the database down) is skipped, not caught up;
  so is a minute the scheduler wakes for over a minute late. `cron_enqueuing` is
  created by `PgQueue.Migration.install_pgmq/1` (so by
  `PgQueue.Migration.up/1` and `mix pgqueue.install` too).

  The job is the entry's worker's own, built by its `new/2`, so it runs like
  any other: the worker's `timeout/1`, `backoff/1`, `on_cancel/2` and
  `on_discard/2` apply, and its retries and snoozes run even once later
  minutes are enqueued. As in Oban, nothing stops the runs of two minutes
  from overlapping, unless the worker is unique (see `PgQueue.Unique`): a
  minute whose job's key is held is claimed and enqueues nothing new.

  An entry is identified by its worker, expression and args, so a changed
  schedule starts afresh, and two entries with the same three raise. The
  queue it enqueues to must be configured on some node, which runs the job,
  and an entry whose `:queue` is not a valid name (see "Queue names" in
  `PgQueue`) raises.

  ## A scheduler of its own

  A library that schedules its own jobs, or one that turns them on at
  runtime, starts another instance under its own supervisor instead of adding
  to the host's crontab:

      children = [{PgQueue.Cron, name: MyLib.Cron, crontab: [{"*/5 * * * *", MyLib.SyncWorker}]}]

  It needs the host to run `PgQueue.child_specs/0`, for the repo and the
  queue its jobs go to. Under the `:inline` and `:manual` testing modes the
  scheduler checks its entries and does not start.
  """

  use GenServer

  require Logger

  alias PgQueue.Config
  alias PgQueue.Cron.Expression
  alias PgQueue.Job

  # The `new/2` options an entry may set besides `:args`.
  @job_opts [:queue, :max_attempts, :metadata, :ack]

  @table "cron_enqueuing"

  @typedoc "`{expression, worker}` or `{expression, worker, opts}`; see the moduledoc."
  @type entry :: {String.t(), module()} | {String.t(), module(), keyword()}

  @doc false
  def child_spec(opts) do
    %{id: Keyword.get(opts, :name, __MODULE__), start: {__MODULE__, :start_link, [opts]}}
  end

  @doc """
  Starts a scheduler. Raises `ArgumentError` for an invalid entry or time
  zone, and returns `:ignore` under the `:inline` and `:manual` testing modes.

  ## Options
    * `:crontab` - the entries (default: the configured `crontab`)
    * `:timezone` - the zone they are read in (default: the configured
      `timezone`, `"Etc/UTC"`)
    * `:name` - the process name and child id (default `PgQueue.Cron`)
  """
  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts \\ []) do
    state = new!(opts)

    if PgQueue.testing_mode() in [:inline, :manual] do
      :ignore
    else
      GenServer.start_link(__MODULE__, state, name: Keyword.get(opts, :name, __MODULE__))
    end
  end

  @doc false
  # Enqueues what is due at `tick`, a whole UTC minute, as the scheduler does
  # at the start of it, given the `start_link/1` options. Returns the jobs it
  # enqueued: those of the entries whose minute it claimed. For tests.
  @spec fire(DateTime.t(), keyword()) :: [Job.t()]
  def fire(tick, opts) do
    {jobs, _state} = run(new!(opts), tick)
    jobs
  end

  @impl GenServer
  def init(state), do: {:ok, schedule(state, DateTime.utc_now())}

  @impl GenServer
  def handle_info(:tick, %{next_tick: tick} = state) do
    now = DateTime.utc_now()

    state =
      if DateTime.diff(now, tick) < 60 do
        {_jobs, state} = run(state, tick)
        state
      else
        Logger.warning("PgQueue.Cron: woke up late, skipping the #{tick} run")
        state
      end

    {:noreply, schedule(state, now)}
  end

  def handle_info(_msg, state), do: {:noreply, state}

  # ── Scheduling ──

  # The next whole minute, past the one just run: a timer that fires a little
  # early must not run that minute again.
  defp schedule(state, now) do
    next = DateTime.add(%{now | second: 0, microsecond: {0, 0}}, 60)

    next =
      if state.next_tick,
        do: Enum.max([next, DateTime.add(state.next_tick, 60)], DateTime),
        else: next

    Process.send_after(self(), :tick, max(DateTime.diff(next, now, :millisecond), 0))
    %{state | next_tick: next}
  end

  defp run(state, tick) do
    local = local_time(tick, state.timezone)

    case Enum.filter(state.entries, &Expression.now?(&1.expression, local)) do
      [] ->
        {[], state}

      due ->
        {Enum.flat_map(due, &enqueue(&1, tick)), state}
    end
  end

  defp local_time(tick, "Etc/UTC"), do: tick
  defp local_time(tick, timezone), do: DateTime.shift_zone!(tick, timezone)

  # Enqueues the entry's job for `tick` when this scheduler claims the minute.
  # The claim and the message commit together: however many schedulers run
  # the minute, one enqueues it, and a failed enqueue gives the minute back.
  # A failure is logged and never stops the other entries.
  defp enqueue(entry, tick) do
    repo = Config.repo()
    job = entry.worker.new(entry.args, entry.opts)

    {:ok, enqueued} =
      repo.transact(fn ->
        if claim?(repo, entry.key, tick) do
          {:ok, job} = PgQueue.insert(job)
          {:ok, [job]}
        else
          {:ok, []}
        end
      end)

    enqueued
  rescue
    error ->
      Logger.error(
        "PgQueue.Cron: could not enqueue #{inspect(entry.worker)} (#{entry.schedule}): " <>
          Exception.message(error)
      )

      []
  end

  # ── cron_enqueuing ──

  @doc """
  The name of the table holding the last minute enqueued for each entry
  (`fired_at`). One row per entry, overwritten each minute: not a history.
  """
  @spec table() :: String.t()
  def table, do: @table

  @doc false
  # The DDL `PgQueue.Migration.install_pgmq/1` runs (idempotent). An earlier
  # version's `cron_logs` is renamed, keeping each entry's last minute, and
  # its `claimed_by` column dropped: nothing reads it, and left `NOT NULL` it
  # would refuse every claim.
  @spec create_sql() :: [String.t()]
  def create_sql do
    [
      """
      DO $$ BEGIN
        IF to_regclass('cron_logs') IS NOT NULL AND to_regclass('#{@table}') IS NULL THEN
          ALTER TABLE cron_logs RENAME TO #{@table};
        END IF;
      END $$
      """,
      "CREATE TABLE IF NOT EXISTS #{@table} (name text PRIMARY KEY, fired_at timestamptz NOT NULL)",
      "ALTER TABLE #{@table} DROP COLUMN IF EXISTS claimed_by"
    ]
  end

  # Whether this scheduler takes the entry's `tick`: the upsert moves the
  # entry's row forward only from an earlier minute. Schedulers claiming the
  # same minute line up on the row lock, and once the first commits the
  # others find it taken.
  defp claim?(repo, name, tick) do
    %{num_rows: rows} =
      repo.query!(
        """
        INSERT INTO #{@table} AS log (name, fired_at) VALUES ($1, $2)
        ON CONFLICT (name) DO UPDATE
          SET fired_at = excluded.fired_at
          WHERE log.fired_at < excluded.fired_at
        RETURNING 1
        """,
        [name, tick]
      )

    rows == 1
  end

  # ── Options ──

  defp new!(opts) do
    entries =
      Enum.map(Keyword.get_lazy(opts, :crontab, fn -> Config.fetch!(:crontab) end), &entry!/1)

    reject_duplicates!(entries)

    %{
      entries: entries,
      timezone: timezone!(Keyword.get_lazy(opts, :timezone, fn -> Config.fetch!(:timezone) end)),
      next_tick: nil
    }
  end

  defp entry!({schedule, worker}), do: entry!({schedule, worker, []})

  defp entry!({schedule, worker, opts} = entry)
       when is_binary(schedule) and is_atom(worker) and is_list(opts) do
    expression = Expression.parse!(schedule)

    unless Code.ensure_loaded?(worker) and function_exported?(worker, :new, 2) do
      raise ArgumentError, "PgQueue.Cron: #{inspect(worker)} is not a PgQueue.Worker"
    end

    {args, job_opts} = Keyword.pop(opts, :args, %{})

    case {args, Keyword.keys(job_opts) -- @job_opts} do
      {args, []} when is_map(args) ->
        # validates now to avoid failing at each due minute
        validate_job!(worker, args, job_opts)

        %{
          key: key(schedule, worker, args),
          schedule: schedule,
          expression: expression,
          worker: worker,
          args: args,
          opts:
            Keyword.update(
              job_opts,
              :metadata,
              cron_metadata(schedule),
              &Map.merge(cron_metadata(schedule), &1)
            )
        }

      _invalid ->
        raise ArgumentError,
              "PgQueue.Cron: invalid options in #{inspect(entry)}: expected :args (a map) " <>
                "and #{Enum.map_join(@job_opts, ", ", &inspect/1)}"
    end
  end

  defp entry!(entry) do
    raise ArgumentError,
          "PgQueue.Cron: invalid crontab entry #{inspect(entry)}: " <>
            "expected {expression, worker} or {expression, worker, opts}"
  end

  defp validate_job!(worker, args, job_opts), do: worker.new(args, job_opts)

  defp cron_metadata(schedule), do: %{cron: true, cron_expr: schedule}

  # What tells one entry's runs apart in the table, the same on every node.
  defp key(schedule, worker, args) when args == %{}, do: "#{inspect(worker)} #{schedule}"
  defp key(schedule, worker, args), do: "#{inspect(worker)} #{schedule} #{:erlang.phash2(args)}"

  # Two entries with one key would take each other's minutes.
  defp reject_duplicates!(entries) do
    entries
    |> Enum.frequencies_by(& &1.key)
    |> Enum.each(fn
      {_key, 1} ->
        :ok

      {key, _count} ->
        raise ArgumentError, "PgQueue.Cron: duplicate crontab entry #{inspect(key)}"
    end)
  end

  defp timezone!(timezone) do
    case DateTime.shift_zone(DateTime.utc_now(), timezone) do
      {:ok, _shifted} ->
        timezone

      {:error, reason} ->
        raise ArgumentError,
              "PgQueue.Cron: cannot read the crontab in #{inspect(timezone)} (#{inspect(reason)}); " <>
                "a zone other than Etc/UTC needs a time zone database"
    end
  end
end

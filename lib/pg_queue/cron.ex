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
  `new/2` options `:queue`, `:max_attempts`, `:meta` and `:ack`. Each job
  enqueued carries `cron: true` and `cron_expr: expression` in its meta.

  `timezone` (default `"Etc/UTC"`) is the zone the expressions are read in.
  Any other zone needs a time zone database (`config :elixir,
  :time_zone_database, ...`, from a library such as `tz` or `tzdata`).

  ## Once per minute, on any number of nodes

  Every node runs the scheduler. At the start of each minute it enqueues the
  entries due then, and a node enqueues an entry only after recording that
  minute as the entry's last run in `pgmq.pgqueue_cron`, in the transaction
  that enqueues the job: whichever node gets there first enqueues it, the
  others find the minute taken, and nodes whose clocks differ by a few seconds
  still agree. A minute when no node runs (a deploy, the database down) is
  skipped, not caught up; so is a minute the scheduler wakes for over a minute
  late. The scheduler creates that table on its first run (pgmq must be
  installed), so it needs no migration.

  An entry is identified by its worker, expression and args, so a changed
  schedule starts afresh, and two entries with the same three raise. The
  queue it enqueues to must be configured on some node, which runs the job.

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

  # One row per entry: the minute it last enqueued for.
  @table "pgmq.pgqueue_cron"

  # The `new/2` options an entry may set besides `:args`.
  @job_opts [:queue, :max_attempts, :meta, :ack]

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
  # enqueued. For tests.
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
        case ensure_table(state) do
          {:ok, state} ->
            results = Enum.map(due, &enqueue_once(&1, tick))
            jobs = for {:ok, job} <- results, job != nil, do: job

            # A failure may be the table gone with a re-installed pgmq
            # schema: look for it again next time.
            {jobs, %{state | table?: :error not in results}}

          :error ->
            {[], state}
        end
    end
  end

  defp local_time(tick, "Etc/UTC"), do: tick
  defp local_time(tick, timezone), do: DateTime.shift_zone!(tick, timezone)

  # Records `tick` as the entry's last run, and enqueues its job when no
  # other node had: one transaction, so a failed enqueue leaves the minute to
  # be claimed again. `{:ok, nil}` when another node had. A failure is logged
  # and never stops the other entries.
  defp enqueue_once(entry, tick) do
    repo = Config.repo()

    repo.transaction(fn ->
      if claim?(repo, entry.key, tick) do
        {:ok, job} = PgQueue.insert(entry.worker.new(entry.args, entry.opts))
        job
      end
    end)
  rescue
    error ->
      Logger.error(
        "PgQueue.Cron: could not enqueue #{inspect(entry.worker)} (#{entry.schedule}): " <>
          Exception.message(error)
      )

      :error
  end

  # Whether this node claimed the entry's `tick`. The row's lock queues up
  # the nodes claiming the same minute: the first inserts the row or moves it
  # forward, and the others, once it commits, find it no longer behind.
  defp claim?(repo, key, tick) do
    %{num_rows: rows} =
      repo.query!(
        """
        INSERT INTO #{@table} AS cron (name, fired_at) VALUES ($1, $2)
        ON CONFLICT (name) DO UPDATE SET fired_at = excluded.fired_at
        WHERE cron.fired_at < excluded.fired_at
        RETURNING 1
        """,
        [key, tick]
      )

    rows == 1
  end

  # Created on the first run, under a lock so nodes booting together don't
  # race to create it.
  defp ensure_table(%{table?: true} = state), do: {:ok, state}

  defp ensure_table(state) do
    repo = Config.repo()

    %{rows: [[exists?]]} = repo.query!("SELECT to_regclass($1) IS NOT NULL", [@table])

    unless exists? do
      {:ok, _} =
        repo.transaction(fn ->
          repo.query!("SELECT pg_advisory_xact_lock(hashtext($1))", [@table])

          repo.query!(
            "CREATE TABLE IF NOT EXISTS #{@table} " <>
              "(name text PRIMARY KEY, fired_at timestamptz NOT NULL)"
          )
        end)
    end

    {:ok, %{state | table?: true}}
  rescue
    error ->
      Logger.error("PgQueue.Cron: could not create #{@table}: " <> Exception.message(error))
      :error
  end

  # ── Options ──

  defp new!(opts) do
    entries =
      Enum.map(Keyword.get_lazy(opts, :crontab, fn -> Config.fetch!(:crontab) end), &entry!/1)

    reject_duplicates!(entries)

    %{
      entries: entries,
      timezone: timezone!(Keyword.get_lazy(opts, :timezone, fn -> Config.fetch!(:timezone) end)),
      table?: false,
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
        %{
          key: key(schedule, worker, args),
          schedule: schedule,
          expression: expression,
          worker: worker,
          args: args,
          opts:
            Keyword.update(
              job_opts,
              :meta,
              cron_meta(schedule),
              &Map.merge(cron_meta(schedule), &1)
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

  defp cron_meta(schedule), do: %{cron: true, cron_expr: schedule}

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

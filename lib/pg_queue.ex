defmodule PgQueue do
  @moduledoc """
  A lightweight background-job system backed by
  [pgmq](https://github.com/pgmq/pgmq) (through `PgQueue.Pgmq`), in the spirit
  of Oban but focused on scalability.

  It provides the behaviors most job systems need:

    * **at-least-once delivery** — jobs are claimed with a visibility timeout, so
      a job whose runner dies mid-flight becomes visible again and is retried;
    * **retries with backoff** — a failing job is rescheduled until its
      `max_attempts` (pgmq's `read_ct`) is reached, then archived as `discarded`;
    * **cancellation** — a worker returning `{:cancel, reason}` archives the job
      as `cancelled` and never retries it;
    * **archive or delete** — a finished job's message is archived as its record
      by default; a completed job's is deleted outright under `ack: :delete`
      or left to its worker under `ack: :ignore` (see "Acknowledgement" in
      `PgQueue.Worker`);
    * **unique jobs** — `unique:` keeps a duplicate from being enqueued while a
      job with the same key is queued, or finished recently, enforced by an
      index on the queue (see `PgQueue.Unique`);
    * **inline testing** — with `testing: :inline`, `insert/1` runs the job
      synchronously at enqueue time, exactly like Oban's inline test mode.

  ## Configuration

      config :pgqueue, PgQueue,
        repo: MyApp.Repo,
        queues: [default: 10, mailers: 5, webhooks: [concurrency: 5, fifo: true]],
        notify: true,
        poll_interval: :timer.seconds(1),
        job_timeout: :timer.minutes(5),
        prune_max_age: 60 * 60 * 24 * 7,
        prune_interval: :timer.hours(1),
        crontab: [{"0 * * * *", MyApp.HourlyWorker}]

  Only `:repo` is required; `PgQueue.Config` holds the default of every other
  key.

  A queue is `name: concurrency`, or `name: [concurrency: n, fifo: true]` for
  strict-FIFO claiming: at most one in-flight message per `x-pgmq-group` (see
  "FIFO queues" in `PgQueue.Chain`, whose workers stamp that group per
  partition). Bare `PgQueue.Worker` jobs on a fifo queue share pgmq's default
  group and so serialize — dedicate fifo queues to chained workloads.

  Any entry may also set `poll_interval`, `job_timeout` and `heartbeat`, which
  override the global ones for that queue's producers.

  `job_timeout` is how long a claimed job stays hidden from other claimers:
  milliseconds (pgmq counts whole seconds, at least one), or `:infinity` (the
  default, a 3-day claim). Without a `heartbeat`, a job whose runner died
  mid-run, as in a crash, is claimed again once it passes, so it must outlast
  the queue's longest run.

  `heartbeat` (milliseconds, off by default) renews a running job's claim
  that often, each time for `job_timeout` more. The claim then lasts as long
  as the job runs, however long that is, and a job whose runner died is
  claimed again within `job_timeout`. A renewal is one small `UPDATE` of the
  job's message, and a job that ends before its first beat makes none. It
  must be shorter than `job_timeout`; a few times shorter lets a claim survive
  a missed beat. Renewals use the repo's pool: jobs that hold a connection
  while they run, as in a long transaction, must leave some of it free, or the
  renewals fail and the claims lapse:

      queues: [default: 10, layouts: [concurrency: 2, job_timeout: 90_000, heartbeat: 20_000]]

  A producer that shuts down, as in a deploy, stops the jobs it is running and
  makes their messages visible again at once, without counting the attempt
  the shutdown cut short, then notifies the queue, so another instance runs
  them right away whatever their `job_timeout`. One that crashes, or whose
  queue was dropped, leaves its jobs running.

  The host app adds `PgQueue.child_specs/0` to its supervision tree, after its
  repo. `PgQueue.Migration` installs pgmq, which keeps every queue's tables in
  its own `pgmq` schema.

  ## Queue names

  A queue's name, an atom or a string, is a lowercase letter followed by
  lowercase letters, digits and `_`, 47 characters at most
  (`PgQueue.Pgmq.valid_name?/1`). pgmq itself accepts others, such as
  `"My_Queue"` or `"my-queue"`, but pgqueue could not acknowledge their jobs,
  which would run again and again. An entry with such a name or `:prefix`
  raises an `ArgumentError` when the queues are started, and so does building
  or inserting a job for such a queue.

  ## Queues created at runtime

  An entry with a `:prefix` option is a prefix entry: it covers every queue
  whose name starts with that string, including queues created after boot (one
  per workflow, tenant or integration), with the same options as any entry.
  Its key only names the group:

      queues: [
        default: 10,
        workflows: [prefix: "wf_", concurrency: 5, poll_interval: 30_000],
        wf_3f9a2c1b: 2
      ]

  An exact entry wins over a prefix entry, and the longest prefix wins between
  prefix entries; two entries with the same prefix raise. `PgQueue.Discovery`
  starts a producer for each matching queue when it appears: within
  `queue_scan_interval` (default `:timer.seconds(30)`) of its creation, or at
  once on every instance with `notify: true` when it was created through
  `PgQueue.Pgmq.create/1`. It stops the producer when the queue is dropped.
  A queue whose producer keeps crashing stops alone, without disturbing the
  other queues, and is started again within `queue_scan_interval`, configured
  queues included. Whoever needs such a queue
  creates it; pgqueue creates no queue for a prefix entry, and a queue that
  matches no entry is not read.

  Each matching queue is polled on every instance, so many idle queues are
  cheaper with `notify: true` and a long `poll_interval` on the prefix entry.
  Total concurrency grows with the number of matching queues, all on one repo
  pool.

  ## Pausing queues

  `pause_queue/1` stops every instance from claiming a queue's jobs, and
  `resume_queue/1` lets them claim again. The pause is kept in the database,
  so it lasts across restarts and deploys until the queue is resumed.
  `pause_all_queues/0` and `resume_all_queues/0` do so for every queue.

  ## Starting and stopping queues

  `start_queue/2` runs a queue the config doesn't, and `stop_queue/2` stops
  running one, on every node with `notify: true` and on the calling node only
  without it, or with `local_only: true`. Neither is stored: a node that
  restarts runs the queues its config says. For a stop that must outlast a
  deploy, use `pause_queue/1`.

  ## Scheduled jobs

  `crontab:` enqueues jobs on a schedule, like `Oban.Plugins.Cron`, once per
  minute whatever the number of nodes; `timezone:` (default `"Etc/UTC"`) is
  the zone its expressions are read in. See `PgQueue.Cron`.

  ## Extensions

  Libraries built on the queue — the workflow engine in
  [pgmq_workflow](https://github.com/saasformula/pgmq_workflow) is one — plug
  in through `PgQueue.Extension` (`extensions: [PgWorkflow.Extension]`) instead
  of the queue knowing about them.
  """

  require Logger

  import PgQueue.Config, only: [repo: 0]

  alias PgQueue.Config
  alias PgQueue.Cron
  alias PgQueue.Heartbeat
  alias PgQueue.Initializer
  alias PgQueue.Job
  alias PgQueue.LocalQueues
  alias PgQueue.Notifier
  alias PgQueue.Pause
  alias PgQueue.Pgmq
  alias PgQueue.Pruner
  alias PgQueue.QueueManager
  alias PgQueue.Queues
  alias PgQueue.Unique
  alias PgQueue.WorkerLog

  # Process-dictionary key for the per-process testing-mode override set by
  # `PgQueue.Testing.with_testing_mode/2`. Mirrors Oban.Testing; production
  # never sets it.
  @testing_mode_key :pg_queue_testing_mode

  # ── Enqueuing ──

  @doc """
  Enqueues a `PgQueue.Job` built by a worker's `new/1`.

  Honors the current testing mode:

    * `:inline` — runs the job synchronously now (raising on failure), like Oban;
    * `:manual` — only inserts the job, so a test can assert it was enqueued;
    * otherwise — inserts the job for a running producer to pick up.

  A job with unique options (see `PgQueue.Unique`) is not inserted while
  another job with its key counts: the job returned then has
  `conflict?: true` and that job's `id` (`nil` in the rare case that job
  left the queue as the insert gave way to it). Inline mode runs it
  regardless.

  Raises an `ArgumentError`, in every mode, when the job's queue has an
  invalid name (see "Queue names" above); `insert_all/2` then enqueues none of
  its jobs.

  ## Options
    * `:schedule_in` - seconds to delay before the job becomes visible. Takes
      precedence over a `schedule_in` carried by the job itself (from `new/2`).
  """
  @spec insert(Job.t(), keyword()) :: {:ok, Job.t()}
  def insert(%Job{} = job, opts \\ []) do
    job = normalize(job)

    case testing_mode() do
      :inline -> insert_inline(job)
      _mode -> insert_enqueue(job, opts)
    end
  end

  @doc """
  Enqueues many `PgQueue.Job`s at once and returns them, in the order given,
  each with its `id` — like `Oban.insert_all/2`, which also returns the list
  rather than `{:ok, list}`.

  Jobs may mix workers, queues and delays. Consecutive jobs that share a
  queue and a delay go out together as one `pgmq.send_batch` statement (pgmq
  takes one delay per batch); when the jobs need more than one batch, every
  batch is sent in one transaction, so either every job is enqueued or none
  is. The jobs of a queue get
  `msg_id`s in the order given, so a `PgQueue.Chain` partition runs them in
  that order, exactly as if each had been inserted with `insert/2`.

  A unique job (see `PgQueue.Unique`) is a batch of its own: it goes through
  the same insert as with `insert/2`, so when its key is held — by a job
  enqueued before, or by an earlier job in the same list — it comes back
  with `conflict?: true` and the holder's `id`, and is not enqueued.

  Unique jobs keep their keys locked until the transaction ends, so two calls
  that share keys in different orders can deadlock. Postgres then rolls one
  back, and it runs again, alone. Inside a transaction of your own it raises
  instead, as that transaction is lost: run it again, or give the jobs of
  every such call the same order.

  Honors the current testing mode like `insert/2`: under `:inline` each job
  runs now, in order, and the first failure raises.

  ## Options
    * `:schedule_in` - seconds to delay every job before it becomes visible.
      Takes precedence over a `schedule_in` carried by each job (from `new/2`).
  """
  @spec insert_all([Job.t()], keyword()) :: [Job.t()]
  def insert_all(jobs, opts \\ []) when is_list(jobs) do
    jobs = Enum.map(jobs, fn %Job{} = job -> normalize(job) end)

    case testing_mode() do
      :inline -> Enum.map(jobs, &elem(insert_inline(&1), 1))
      _mode -> insert_all_enqueue(jobs, opts)
    end
  end

  # Normalize args/metadata to string keys up front so a worker sees the same
  # shape whether it runs inline (in-memory) or after a JSON/jsonb round-trip
  # through the queue — matching how Oban stringifies args at build time. The
  # queue is checked again here: a job need not come from a worker's `new/2`.
  # Nor need it be new: one an earlier insert returned with `conflict?: true`
  # may be inserted again, and says so only if it conflicts again.
  defp normalize(%Job{} = job) do
    Queues.validate_name!(job.queue)

    %{
      job
      | args: json_normalize(job.args),
        metadata: json_normalize(job.metadata),
        conflict?: false
    }
  end

  @doc """
  Adds a step named `name` to `multi` that enqueues `job` — a `PgQueue.Job`,
  or a function of the changes so far returning one — like `insert/2`. The
  step's result is the enqueued job, and the job commits or rolls back with
  the rest of the multi.
  """
  @spec insert(Ecto.Multi.t(), term(), Job.t() | (map() -> Job.t()), keyword()) ::
          Ecto.Multi.t()
  def insert(%Ecto.Multi{} = multi, name, job_or_fun, opts \\ []) do
    Ecto.Multi.run(multi, name, fn _repo, changes ->
      resolve(job_or_fun, changes)
      |> insert(opts)
    end)
  end

  @doc """
  Adds a step named `name` to `multi` that enqueues `jobs` — a list, or a
  function of the changes so far returning one — like `insert_all/2`. The
  step's result is the list of enqueued jobs.
  """
  @spec insert_all(Ecto.Multi.t(), term(), [Job.t()] | (map() -> [Job.t()]), keyword()) ::
          Ecto.Multi.t()
  def insert_all(%Ecto.Multi{} = multi, name, jobs_or_fun, opts \\ []) do
    Ecto.Multi.run(multi, name, fn _repo, changes ->
      resolve(jobs_or_fun, changes)
      |> insert_all(opts)
      |> then(&{:ok, &1})
    end)
  end

  defp resolve(fun, changes) when is_function(fun, 1), do: fun.(changes)
  defp resolve(value, _changes), do: value

  defp json_normalize(map) when is_map(map), do: Jason.decode!(Jason.encode!(map))

  defp insert_enqueue(%Job{} = job, opts) do
    send_opts = [delay: delay(job, opts), group: chain_group(job)]

    # Checked again here for a job built or changed without new/2.
    case Unique.normalize!(job.unique, job.ack) do
      nil ->
        {:ok, msg_id} = Pgmq.send(job.queue, encode(job), send_opts)
        {:ok, %{job | id: msg_id}}

      %{finished: finished, period: period} = unique ->
        job = %{job | unique: unique}
        send_opts = [finished: finished, period: period] ++ send_opts

        case Pgmq.send_unique(job.queue, encode(job), Unique.key(job), send_opts) do
          {:ok, msg_id} -> {:ok, %{job | id: msg_id}}
          {:conflict, msg_id} -> {:ok, %{job | id: msg_id, conflict?: true}}
        end
    end
  end

  defp delay(%Job{} = job, opts), do: Keyword.get(opts, :schedule_in) || job.schedule_in || 0

  # Batching only consecutive jobs keeps each queue's `msg_id`s in the order
  # given: grouping a job with a later one of the same queue and delay would
  # number it ahead of a job in between that has another delay.
  defp insert_all_enqueue(jobs, opts) do
    case Enum.chunk_by(jobs, &batch_key(&1, opts)) do
      [] ->
        []

      [_one_batch] ->
        send_batch(jobs, opts)

      batches ->
        # A deadlock aborts the caller's transaction too: only the caller can
        # run that one again.
        unique? = Enum.any?(jobs, &(&1.unique not in [nil, false]))
        lock = if unique? and not repo().in_transaction?(), do: :shared
        send_batches(batches, opts, lock)
    end
  end

  # A unique insert keeps its key locked until the transaction ends, so two
  # calls that share keys in different orders can deadlock. Postgres rolls one
  # of them back, and it runs again, alone: the calls share a lock that the
  # second run takes for itself, since it would soon deadlock again with a
  # call still taking the same keys.
  defp send_batches(batches, opts, lock) do
    {:ok, jobs} =
      repo().transact(fn ->
        if lock, do: Pgmq.lock_unique_batches(lock)
        {:ok, Enum.flat_map(batches, &send_batch(&1, opts))}
      end)

    jobs
  rescue
    error in Postgrex.Error ->
      if lock == :shared and match?(%{code: :deadlock_detected}, error.postgres),
        do: send_batches(batches, opts, :exclusive),
        else: reraise(error, __STACKTRACE__)
  end

  # A unique job's key is shared by no other job, so it is a batch of its own.
  defp batch_key(%Job{unique: unique} = job, opts) when unique in [nil, false],
    do: {to_string(job.queue), delay(job, opts)}

  defp batch_key(%Job{}, _opts), do: make_ref()

  # A unique job goes through the unique insert, as with insert/2.
  defp send_batch([%Job{unique: unique} = job], opts) when unique not in [nil, false] do
    {:ok, job} = insert_enqueue(job, opts)
    [job]
  end

  defp send_batch([first | _] = jobs, opts) do
    {:ok, msg_ids} =
      Pgmq.send_batch(first.queue, Enum.map(jobs, &encode/1),
        delay: delay(first, opts),
        groups: Enum.map(jobs, &chain_group/1)
      )

    Enum.zip_with(jobs, msg_ids, fn job, msg_id -> %{job | id: msg_id} end)
  end

  # A chained worker's jobs carry their partition as the pgmq FIFO group, so a
  # `fifo: true` queue claims them strictly in order (at most one in flight per
  # partition) — the chain's execution gate then only has policy work left.
  defp chain_group(%Job{worker: worker} = job) do
    if Code.ensure_loaded?(worker) and function_exported?(worker, :__chain_group__, 1) do
      worker.__chain_group__(job)
    else
      nil
    end
  end

  # Inline mode mirrors Oban `testing: :inline`: run the job in-process at enqueue
  # time and raise on a genuine failure so the test surfaces it.
  defp insert_inline(%Job{} = job) do
    job = %{job | attempt: 1}

    case run_job(job) do
      {:error, reason} ->
        raise "PgQueue inline job #{inspect(job.worker)} failed: #{inspect(reason)}"

      _ok_cancel_discard_or_snooze ->
        {:ok, job}
    end
  end

  # ── Execution ──

  @doc """
  Runs a claimed pgmq `message` end to end: rebuilds the job, runs its worker, and
  applies the outcome (archive / retry / discard). Returns the outcome tag.

  A message that cannot even be rebuilt into a job (a malformed payload) is
  archived as `discarded`: it could never run anywhere, and leaving it on the
  queue would make every future claim trip over it again.
  """
  @spec execute(Pgmq.queue(), Pgmq.message()) :: atom()
  def execute(queue, message) do
    case safe_decode(queue, message) do
      {:ok, job} -> apply_result(queue, job, run_job(job))
      {:error, error} -> discard_undecodable(queue, message, error)
    end
  end

  @doc false
  @spec safe_decode(Pgmq.queue(), Pgmq.message()) :: {:ok, Job.t()} | {:error, Exception.t()}
  def safe_decode(queue, message) do
    {:ok, decode(queue, message)}
  rescue
    error -> {:error, error}
  end

  # Archiving is itself rescued: failing to discard a poison message must not
  # take the claimer down — the message just stays claimed until its visibility
  # timeout and is discarded on a later claim.
  @doc false
  @spec discard_undecodable(Pgmq.queue(), Pgmq.message(), Exception.t()) :: :discarded
  def discard_undecodable(queue, %{msg_id: msg_id} = message, error) do
    Logger.error(
      "PgQueue: discarding undecodable message #{msg_id} on #{queue}: " <>
        Exception.message(error)
    )

    Pgmq.archive(
      queue,
      msg_id,
      "discarded",
      %{reason: "undecodable: " <> Exception.message(error)},
      same_message(message[:enqueued_at])
    )

    :discarded
  rescue
    archive_error ->
      Logger.error(
        "PgQueue: could not archive undecodable message #{msg_id} on #{queue}: " <>
          inspect(archive_error)
      )

      :discarded
  end

  @doc """
  Runs an already-claimed, decoded `job` and acknowledges its own outcome —
  `run_job/1` then `apply_result/3` — in the calling process. This is what
  `PgQueue.Producer` tasks run, so the ack does not depend on the producer
  being alive when the job finishes: a job that completes while its producer
  is restarting is archived normally instead of staying claimed until the
  visibility timeout re-runs it.

  The ack is rescued: once the worker has run, an ack failure (a database
  blip at archive time) must not crash this process — the crash would reach
  the producer as a `:DOWN` and be re-applied as `{:error, _}`, which on a
  final attempt would archive a *successful* run as `discarded`. Logging and
  leaving the message claimed keeps the record truthful, and the visibility
  timeout re-delivers it exactly as it always re-delivered unacknowledged
  jobs.

  ## Options

    * `:heartbeat` - renews the job's claim every this many milliseconds
      while it runs, and stops before the outcome is applied (the queue's
      `heartbeat`). Off when `nil`, the default.
    * `:claim` - with `:heartbeat`, the seconds each renewal hides the
      message for, counted from the renewal (the queue's `job_timeout`).
  """
  @spec execute_claimed(Pgmq.queue(), Job.t(), keyword()) :: atom()
  def execute_claimed(queue, %Job{} = job, opts \\ []) do
    outcome = Heartbeat.around(queue, job, opts, fn -> run_job(job) end)
    apply_claimed_result(queue, job, outcome)
  end

  defp apply_claimed_result(queue, job, outcome) do
    apply_result(queue, job, outcome)
  rescue
    error ->
      Logger.error(
        "PgQueue: applying the #{inspect(elem(outcome, 0))} outcome of msg_id=#{job.id} " <>
          "on #{queue} failed, leaving it claimed for visibility-timeout redelivery: " <>
          inspect(error)
      )

      :apply_failed
  end

  @doc """
  Runs `worker.perform/1`, mapping its return value to an outcome and trapping
  raises/exits/throws so a crashing job becomes a retryable `{:error, _}` rather
  than taking the caller down.

  The mapping mirrors `Oban.Queue.Executor` (checked against Oban's source):

    * `:ok` / `{:ok, value}` → success (archived `completed`)
    * `{:cancel, reason}` → cancelled, never retried
    * `:discard` / `{:discard, reason}` → discarded
    * `{:snooze, seconds}` → rescheduled without consuming an attempt
    * `{:error, reason}` → retried, or discarded past `max_attempts`
    * a raise / exit / throw → logged with its stacktrace (which Oban preserves
      on the failed job) and reported as `{:error, _}`, so it retries
    * running past the worker's `timeout/1` → killed, `{:error, {:timeout, ms}}`
    * any other value → logged as a warning and treated as success, exactly like
      Oban, since re-running a deterministic non-error return can never succeed

  A job whose stored worker name did not resolve to a known module when it was
  decoded (its `worker` is still a string) fails with
  `{:error, {:unknown_worker, name}}`: it retries with backoff — during a
  rolling deploy a newer node that has the module can claim it meanwhile — and
  a worker that no longer exists anywhere discards after `max_attempts`. A job
  whose stored ack mode is not recognized decodes with `ack: :invalid` and
  fails with `{:error, {:unknown_ack, :invalid}}` the same way, instead of
  running under acknowledgement semantics this node cannot honor.
  """
  @spec run_job(Job.t()) ::
          {:ok, term()}
          | {:cancel, term()}
          | {:discard, term()}
          | {:snooze, non_neg_integer()}
          | {:error, term()}
  def run_job(%Job{worker: worker}) when is_binary(worker) do
    Logger.warning("PgQueue: unknown worker #{worker} (module not loaded on this node)")
    {:error, {:unknown_worker, worker}}
  end

  def run_job(%Job{worker: worker, ack: :invalid}) do
    Logger.warning("PgQueue: invalid ack mode set on worker #{worker}")
    {:error, {:unknown_ack, :invalid}}
  end

  def run_job(%Job{worker: worker} = job) do
    case run_timeout(worker, job) do
      :infinity -> perform(job)
      ms -> perform_within(job, ms)
    end
  end

  # Runs perform/1 in this (the job's own) process inside a
  # `[:pgqueue, :job, ...]` telemetry span — `:telemetry.span/3` semantics,
  # mirroring Oban's `[:oban, :job, ...]` events — and records a non-ok
  # result in `worker_logs` once perform/1 has returned.
  defp perform(%Job{worker: worker} = job) do
    metadata = %{job: job, worker: worker, queue: job.queue, attempt: job.attempt}
    start = emit_start(metadata)

    {raw, outcome} =
      try do
        result = worker.perform(job)
        {result, resolve_perform(result, worker)}
      rescue
        exception ->
          job_exception(metadata, start, :error, exception, __STACKTRACE__)
      catch
        kind, reason ->
          job_exception(metadata, start, kind, reason, __STACKTRACE__)
      end

    emit_stop(metadata, start, raw, outcome)
    WorkerLog.record(job, raw)
    outcome
  end

  defp emit_start(metadata) do
    start = System.monotonic_time()

    :telemetry.execute(
      [:pgqueue, :job, :start],
      %{system_time: System.system_time(), monotonic_time: start},
      metadata
    )

    start
  end

  # A raise / exit / throw already emitted `:exception` (job_exception/5).
  defp emit_stop(_metadata, _start, {:exception, _kind, _reason}, _outcome), do: :ok

  defp emit_stop(metadata, start, raw, outcome) do
    stop = System.monotonic_time()

    :telemetry.execute(
      [:pgqueue, :job, :stop],
      %{duration: stop - start, monotonic_time: stop},
      Map.merge(metadata, %{result_kind: elem(outcome, 0), result: raw, state: state_of(outcome)})
    )
  end

  defp job_exception(metadata, start, kind, reason, stacktrace) do
    stop = System.monotonic_time()

    :telemetry.execute(
      [:pgqueue, :job, :exception],
      %{duration: stop - start, monotonic_time: stop},
      Map.merge(metadata, %{
        kind: kind,
        reason: reason,
        stacktrace: stacktrace,
        result_kind: :exception
      })
    )

    {{:exception, kind, reason}, {:error, crash(metadata.worker, kind, reason, stacktrace)}}
  end

  # Oban-style job state the outcome leads to (before retry bookkeeping).
  defp state_of({:ok, _}), do: :success
  defp state_of({:cancel, _}), do: :cancelled
  defp state_of({:discard, _}), do: :discard
  defp state_of({:snooze, _}), do: :snoozed
  defp state_of({:error, _}), do: :failure

  defp run_timeout(worker, job) do
    if Code.ensure_loaded?(worker) and function_exported?(worker, :timeout, 1),
      do: worker.timeout(job),
      else: :infinity
  end

  # A worker's timeout/1 bounds the attempt: it runs in a linked task that is
  # killed once the time is up, failing the attempt like any error. The
  # caller's testing mode travels with it (the sandbox follows $callers).
  defp perform_within(%Job{} = job, ms) do
    mode = Process.get(@testing_mode_key)

    task =
      Task.async(fn ->
        if mode, do: Process.put(@testing_mode_key, mode)
        perform(job)
      end)

    case Task.yield(task, ms) || Task.shutdown(task, :brutal_kill) do
      {:ok, outcome} ->
        outcome

      {:exit, reason} ->
        {:error, {:exit, reason}}

      nil ->
        Logger.warning("PgQueue: #{inspect(job.worker)} timed out after #{ms}ms")
        {:error, {:timeout, ms}}
    end
  end

  # Map a worker's return value to an outcome tuple. Multiple clauses (rather than
  # one `case`) so the recognized shapes read as a spec — mirroring Oban's executor.
  defp resolve_perform(:ok, _worker), do: {:ok, :ok}
  defp resolve_perform({:ok, value}, _worker), do: {:ok, value}
  defp resolve_perform(:discard, _worker), do: {:discard, :discarded}
  defp resolve_perform({:cancel, reason}, _worker), do: {:cancel, reason}
  defp resolve_perform({:discard, reason}, _worker), do: {:discard, reason}

  defp resolve_perform({:snooze, seconds}, _worker)
       when is_integer(seconds) and seconds >= 0,
       do: {:snooze, seconds}

  defp resolve_perform({:error, reason}, _worker), do: {:error, reason}

  defp resolve_perform(other, worker) do
    Logger.warning(
      "PgQueue: #{inspect(worker)} returned an unexpected value, treating as success: " <>
        inspect(other)
    )

    {:ok, other}
  end

  # Log the full crash — kind, reason and stacktrace, the way Oban preserves the
  # stacktrace on the failed job — and reduce it to a concise, persistable reason
  # for the retry/discard record.
  defp crash(worker, kind, reason, stacktrace) do
    Logger.error(
      "PgQueue: #{inspect(worker)} crashed: " <> Exception.format(kind, reason, stacktrace)
    )

    case kind do
      :error -> {:exception, Exception.normalize(:error, reason, stacktrace)}
      _kind -> {kind, reason}
    end
  end

  @doc """
  Applies a `run_job/1` outcome to the queue: acknowledges terminal jobs,
  reschedules retries with backoff, and discards jobs that have exhausted
  `max_attempts`. A completed job's message is archived, deleted under
  `ack: :delete`, or left to the worker under `ack: :ignore`; a cancelled or
  discarded job's message is always archived with its outcome.
  """
  @spec apply_result(Pgmq.queue(), Job.t(), tuple()) :: atom()
  def apply_result(queue, %Job{} = job, outcome) do
    case outcome do
      {:ok, _value} ->
        acknowledge(queue, job, "completed", %{})
        :completed

      {:cancel, reason} ->
        archive(queue, job, "cancelled", %{reason: describe(reason)})
        :cancelled

      {:discard, reason} ->
        archive(queue, job, "discarded", %{reason: describe(reason)})
        :discarded

      {:snooze, seconds} ->
        Pgmq.snooze(queue, job.id, seconds, same_message(job.enqueued_at))
        :snoozed

      {:error, reason} ->
        retry_or_discard(queue, job, reason)
    end
  end

  defp retry_or_discard(queue, %Job{attempt: attempt, max_attempts: max} = job, reason)
       when attempt >= max do
    Logger.warning(
      "PgQueue: #{inspect(job.worker)} exhausted #{max} attempts, discarding: " <>
        inspect(reason)
    )

    # The worker's on_discard/2 runs first: should it fail, the message stays
    # claimed and its redelivery discards it again, instead of an acknowledged
    # message leaving whatever the hook keeps in sync behind.
    on_discard(job, reason)
    archive(queue, job, "discarded", %{reason: describe(reason), attempts: attempt})
    :discarded
  end

  defp retry_or_discard(queue, %Job{} = job, reason) do
    backoff = backoff_seconds(job)

    Logger.info(
      "PgQueue: #{inspect(job.worker)} attempt #{job.attempt}/#{job.max_attempts} " <>
        "failed, retrying in #{backoff}s: #{inspect(reason)}"
    )

    Pgmq.set_vt(queue, job.id, backoff, same_message(job.enqueued_at))
    :retried
  end

  # Only a completed job follows its `ack`: archived, deleted, or left to its
  # worker under `:ignore`. A cancelled or discarded job is always archived.
  # Archiving and deleting are no-ops on a message already gone (an extension
  # archived it, or the producer's :DOWN fallback re-applies an outcome), so
  # the first acknowledgement stands.
  defp acknowledge(_queue, %Job{ack: :ignore}, _status, _metadata), do: :ok

  defp acknowledge(queue, %Job{ack: :delete} = job, _status, _metadata),
    do: Pgmq.delete(queue, job.id, same_message(job.enqueued_at))

  defp acknowledge(queue, %Job{} = job, status, metadata),
    do: archive(queue, job, status, metadata)

  defp archive(queue, %Job{} = job, status, metadata),
    do: Pgmq.archive(queue, job.id, status, metadata, same_message(job.enqueued_at))

  # An outcome is applied to the message that was claimed, told by its
  # `enqueued_at` as well as its `msg_id`: a queue dropped and created again
  # under the same name numbers its messages from 1 again, and a job still
  # running from the old queue must not acknowledge a new one.
  defp same_message(%DateTime{} = enqueued_at), do: [enqueued_at: enqueued_at]
  defp same_message(_unknown), do: []

  # ── Pausing ──

  @doc """
  Pauses `queue` on every instance, like `Oban.pause_queue/1`: no producer
  claims its jobs until `resume_queue/1`. The jobs already running finish, and
  jobs can still be enqueued.

  The pause is a row in the `paused_queues` table, so it also holds on
  instances started later and across restarts and deploys. Each producer reads
  it in the statement that claims, so it takes effect at every instance's next
  claim, with no message between them: a claim already under way when the
  pause commits still starts its jobs.

  Returns `{:error, :unknown_queue}` when pgmq has no such queue. Pausing a
  paused queue changes nothing. A queue dropped and created again under the
  same name stays paused. `drain_queue/2` ignores pauses, as
  `Oban.drain_queue/2` does.
  """
  @spec pause_queue(Pgmq.queue()) :: :ok | {:error, :unknown_queue}
  defdelegate pause_queue(queue), to: Pause, as: :pause

  @doc """
  Resumes a queue `pause_queue/1` paused, on every instance. Its producers
  claim again at their next poll; the one on this instance, and with `notify:
  true` those on every instance, are woken at once. Resuming a queue that is
  not paused changes nothing.
  """
  @spec resume_queue(Pgmq.queue()) :: :ok
  defdelegate resume_queue(queue), to: Pause, as: :resume

  @doc """
  Pauses every queue, like `Oban.pause_all_queues/1`: `pause_queue/1` for each
  queue in the database, those created at runtime included, in one statement.

  It covers the queues that exist at that moment. One created later is not
  paused. `resume_queue/1` can still resume a single queue afterwards.
  """
  @spec pause_all_queues() :: :ok
  defdelegate pause_all_queues(), to: Pause, as: :pause_all

  @doc """
  Resumes every paused queue, as `resume_queue/1` does for one, whether
  `pause_all_queues/0` or `pause_queue/1` paused it.
  """
  @spec resume_all_queues() :: :ok
  defdelegate resume_all_queues(), to: Pause, as: :resume_all

  @doc "Whether `queue` is paused (`pause_queue/1`)."
  @spec queue_paused?(Pgmq.queue()) :: boolean()
  defdelegate queue_paused?(queue), to: Pause, as: :paused?

  @doc "The names of the paused queues, sorted."
  @spec paused_queues() :: [String.t()]
  defdelegate paused_queues(), to: Pause, as: :list

  # ── Starting and stopping ──

  @doc """
  Starts running `queue`, one the config doesn't run or one `stop_queue/2`
  stopped, like `Oban.start_queue/2`. It is then polled, woken by the
  notifier and pruned like a configured queue, until it is stopped or the
  node restarts.

      PgQueue.start_queue("imports", concurrency: 5)

  With `notify: true` every node running pgqueue on this database starts it;
  without it, only this node does.

  With `notify: true` a call made in a transaction takes effect when it
  commits, on this node too, and not at all if it rolls back, so a queue can be
  created and started in one transaction. Outside a transaction it returns once
  this node made the change. A start on this node only (`local_only: true`, or
  without `notify: true`) is made at once, whatever becomes of the transaction,
  and needs a queue whose creation is committed.

  ## Options

    * `:concurrency`, `:fifo`, `:poll_interval`, `:job_timeout`,
      `:heartbeat` - as in a `queues:` entry. One left out comes from the entry the config has for the
      queue (exact or prefix), else is an entry's default (a concurrency of 1);
    * `:local_only` - `true` starts the queue on this node only.

  Returns:

    * `:ok` - the queue runs here, or will once the transaction commits. If it
      already did, its options stay as they were: stop it first to change them.
      If it was still finishing its jobs after a stop, it carries on with the
      options given;
    * `{:error, :unknown_queue}` - pgmq has no such queue, and pgqueue creates
      none the config doesn't name (`PgQueue.Pgmq.create/1` does);
    * `{:error, :not_running}` - `child_specs/0`'s processes don't run on this
      node, or run in a testing mode. Nothing was started anywhere;
    * `{:error, :start_failed}` - the queue could not be started here. The
      reason is logged, and it is tried again every `queue_scan_interval`.

  Raises an `ArgumentError` for an invalid queue name or option, or when the
  queue would get a `heartbeat` that isn't shorter than its `job_timeout`.

  The jobs of a queue the config doesn't name carry its name as a string.
  Stop such a queue before dropping it: only a node with a prefix entry
  notices that it is gone.
  """
  @spec start_queue(Pgmq.queue(), keyword()) ::
          :ok | {:error, :unknown_queue | :not_running | :start_failed}
  def start_queue(queue, opts \\ []), do: QueueManager.start_queue(queue, opts)

  @doc """
  Stops running `queue`, configured or not, like `Oban.stop_queue/2`. Nothing
  more is claimed; the jobs already running finish, and are not waited for by
  this call (a node that shuts down first hands them back to the queue). The
  messages stay on the queue, and jobs can still be enqueued.

  With `notify: true` every node stops it; without it, only this node does.

  With `notify: true` a call made in a transaction takes effect when it
  commits, on this node too, and not at all if it rolls back. Outside a
  transaction it returns once this node made the change. A stop on this node
  only (`local_only: true`, or without `notify: true`) is made at once,
  whatever becomes of the transaction.

  The queue stays stopped until `start_queue/2` or until the node restarts,
  which goes back to the config. `pause_queue/1` lasts across restarts.

  ## Options

    * `:local_only` - `true` stops the queue on this node only. It needs no
      database, unlike telling the other nodes.

  Returns `:ok`, also for a queue that doesn't run here; one matching a prefix
  entry is then not started when it appears. Returns `{:error, :not_running}`,
  having stopped nothing anywhere, when `child_specs/0`'s processes don't run on
  this node. Raises an `ArgumentError` for an invalid queue name or option.
  """
  @spec stop_queue(Pgmq.queue(), keyword()) :: :ok | {:error, :not_running}
  def stop_queue(queue, opts \\ []), do: QueueManager.stop_queue(queue, opts)

  # ── Draining (synchronous processing; used by tests and maintenance) ──

  @doc """
  Synchronously claims and runs every currently-visible job on `queue` until it is
  drained, returning an outcome summary. Mirrors `Oban.drain_queue/2`. Jobs that
  fail and are rescheduled for a later retry are left in place (their backoff has
  not elapsed), so a single drain terminates.

  With `with_scheduled: true` (Oban's option of the same name), scheduled,
  snoozed and retry-backoff jobs are made visible again before every pass, and
  passes repeat until the queue is empty — this is how tests drive
  `PgQueue.Chain` (and gated extension jobs) to completion, since gated jobs
  re-snooze until what they wait on finishes. A job that never stops snoozing
  (e.g. a held chain) would loop forever, so passes are bounded by `:max_passes`.

  ## Options
    * `:vt` - visibility timeout (seconds) applied while a job runs (default `60`)
    * `:batch` - how many jobs to claim per round (default `50`)
    * `:with_scheduled` - also run scheduled/snoozed jobs, repeatedly, until the
      queue drains (default `false`)
    * `:max_passes` - upper bound on `with_scheduled: true` passes (default `50`)
  """
  @spec drain_queue(Pgmq.queue(), keyword()) :: %{optional(atom()) => non_neg_integer()}
  def drain_queue(queue, opts \\ []) do
    vt = Keyword.get(opts, :vt, 60)
    batch = Keyword.get(opts, :batch, 50)

    if Keyword.get(opts, :with_scheduled, false) do
      max_passes = Keyword.get(opts, :max_passes, 50)
      drain_scheduled_loop(queue, vt, batch, new_summary(), max_passes)
    else
      drain_loop(queue, vt, batch, new_summary())
    end
  end

  defp drain_loop(queue, vt, batch, summary) do
    case Pgmq.read(queue, vt, batch) do
      [] ->
        summary

      messages ->
        summary =
          Enum.reduce(messages, summary, fn message, acc ->
            tally(acc, execute(queue, message))
          end)

        drain_loop(queue, vt, batch, summary)
    end
  end

  defp drain_scheduled_loop(_queue, _vt, _batch, summary, 0), do: summary

  defp drain_scheduled_loop(queue, vt, batch, summary, passes) do
    Pgmq.make_all_visible(queue)
    summary = drain_loop(queue, vt, batch, summary)

    if Pgmq.list(queue) == [] do
      summary
    else
      drain_scheduled_loop(queue, vt, batch, summary, passes - 1)
    end
  end

  # ── Serialization ──

  @doc """
  The pgmq message payload for `job` — what `insert/1` sends: its worker,
  args, `max_attempts` and metadata (under `"meta"`), plus `"ack" => "delete"`
  for a job that is deleted rather than archived when it finishes (the
  default, `:archive`, is left out, so such payloads are unchanged). For
  extensions that enqueue jobs themselves.
  """
  @spec encode(Job.t()) :: map()
  def encode(%Job{} = job) do
    put_ack(
      %{
        "worker" => to_string(job.worker),
        "args" => job.args,
        "max_attempts" => job.max_attempts,
        "meta" => job.metadata || %{}
      },
      job.ack
    )
  end

  defp put_ack(payload, :archive), do: payload
  defp put_ack(payload, ack), do: Map.put(payload, "ack", Atom.to_string(ack))

  @doc """
  Rebuilds the `PgQueue.Job` a claimed pgmq `message` carries (the inverse of
  `encode/1`, plus the claim's `msg_id`, `read_ct` and `enqueued_at`).
  """
  @spec decode(Pgmq.queue(), Pgmq.message()) :: Job.t()
  def decode(queue, %{
        msg_id: msg_id,
        read_ct: read_ct,
        enqueued_at: enqueued_at,
        message: message
      }) do
    max_attempts = Map.get(message, "max_attempts") || PgQueue.Worker.default_max_attempts()

    %Job{
      id: msg_id,
      queue: queue,
      worker: to_worker(message["worker"]),
      args: message["args"] || %{},
      max_attempts: max_attempts,
      attempt: read_ct,
      enqueued_at: enqueued_at,
      ack: to_ack(message["ack"]),
      metadata: message["meta"] || %{}
    }
  end

  # Workers are compiled modules, so their atoms already exist —
  # `to_existing_atom` avoids the unbounded-atom risk of `to_atom` on stored
  # data. A name with no live atom stays a string, so the job still decodes and
  # `run_job/1` fails it through the ordinary retry/discard path (see
  # `PgQueue.Job`) instead of the decode raising in whatever process claimed it.
  defp to_worker(worker) when is_binary(worker) do
    String.to_existing_atom(worker)
  rescue
    ArgumentError -> worker
  end

  defp to_ack(nil), do: :archive
  defp to_ack("archive"), do: :archive
  defp to_ack("delete"), do: :delete
  defp to_ack("ignore"), do: :ignore
  defp to_ack(_unknown_mode), do: :invalid

  # ── Supervision / config ──

  @doc """
  Child specs for the queue subsystem: the task supervisor, plus — outside the
  `:inline` / `:manual` testing modes — the queue initializer, the producer
  registry, each extension's children, the archive pruner, the supervisor of
  this node's queues (with a prefix entry, `PgQueue.Discovery` too), with
  `notify: true` the `PgQueue.Notifier`, and with a `crontab` the
  `PgQueue.Cron` scheduler. Add them to the host app's supervision tree after
  its repo.
  """
  @spec child_specs() :: [Supervisor.child_spec() | {module(), keyword()}]
  def child_specs do
    [{Task.Supervisor, name: PgQueue.TaskSupervisor} | queue_children()]
  end

  defp queue_children do
    if testing_mode() in [:inline, :manual] do
      []
    else
      config = Config.all()
      queues = Queues.parse!(config[:queues])
      :ok = Queues.check_heartbeats!(queues, config)
      queue_names = Enum.map(queues.exact, fn {queue, _opts} -> queue end)

      pruner =
        {Pruner,
         queues: queue_names,
         max_age: config[:prune_max_age],
         interval: config[:prune_interval],
         extensions: config[:extensions]}

      notifier =
        if config[:notify] do
          [
            {Notifier,
             queues: queue_names,
             throttle_ms: config[:notify_throttle_ms],
             extensions: config[:extensions],
             discovery: queues.prefixes != []}
          ]
        else
          []
        end

      # Every queue this node runs.
      local_queues =
        {LocalQueues,
         queues: queues,
         scan_interval: config[:queue_scan_interval],
         poll_interval: config[:poll_interval],
         job_timeout: config[:job_timeout],
         heartbeat: config[:heartbeat],
         notify: config[:notify]}

      cron =
        if config[:crontab] != [],
          do: [{Cron, crontab: config[:crontab], timezone: config[:timezone]}],
          else: []

      # worker_logs' partition upkeep, on a scheduler of its own (UTC).
      cron =
        case PgQueue.WorkerLog.Maintenance.crontab(config) do
          [] -> cron
          entries -> cron ++ [{Cron, name: PgQueue.WorkerLog.Cron, crontab: entries}]
        end

      # The initializer provisions every configured queue before the producers
      # and notifier read them, so the enqueue path never creates on demand.
      # Prefix entries name no queue to create.
      initializer = {Initializer, queues: queue_names}

      # Extension children start before the notifier that dispatches to them.
      # The queues do too: under a host's `:rest_for_one`, a notifier that
      # crashed would otherwise restart them, and lose which ones are stopped.
      # Starting after them, it covers those that run.
      [initializer, {Registry, keys: :unique, name: PgQueue.Registry}] ++
        PgQueue.Extension.child_specs(config) ++
        [pruner, local_queues] ++ notifier ++ cron
    end
  end

  @doc """
  The current testing mode: a per-process override (set by
  `PgQueue.Testing.with_testing_mode/2`) or the configured default. `nil` in
  dev/prod, where producers do the work.
  """
  @spec testing_mode() :: :inline | :manual | nil
  def testing_mode do
    Process.get(@testing_mode_key) || Config.fetch!(:testing)
  end

  # ── Helpers ──

  # The worker's backoff/1 (see PgQueue.Worker), falling back to the default
  # exponential backoff with jitter — the shape of Oban's — for a worker that
  # does not define one (or no longer exists), or one that raises.
  defp backoff_seconds(%Job{worker: worker} = job) do
    if worker_exports?(worker, :backoff, 1),
      do: worker.backoff(job),
      else: PgQueue.Worker.backoff_seconds(job.attempt)
  rescue
    _error -> PgQueue.Worker.backoff_seconds(job.attempt)
  end

  defp on_discard(%Job{worker: worker} = job, reason) do
    if worker_exports?(worker, :on_discard, 2), do: worker.on_discard(job, reason)
  end

  defp worker_exports?(worker, function, arity) do
    is_atom(worker) and Code.ensure_loaded?(worker) and
      function_exported?(worker, function, arity)
  end

  defp new_summary, do: %{completed: 0, cancelled: 0, discarded: 0, retried: 0, snoozed: 0}

  defp tally(summary, outcome), do: Map.update(summary, outcome, 1, &(&1 + 1))

  defp describe(reason) when is_binary(reason), do: reason
  defp describe(reason), do: inspect(reason)
end

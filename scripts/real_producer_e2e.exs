# Validates PgQueue against a REAL Postgres connection running pgmq — no Ecto
# SQL sandbox.
#
# Exercises the live `PgQueue.Producer` over real wall-clock time, covering the
# behaviors the sandboxed test suite fundamentally cannot (the sandbox pins
# `now()` at the transaction start and shares one connection):
#
#   * a producer polling + claiming + running + archiving jobs end to end
#   * true concurrency (multiple jobs in flight at once)
#   * retries with REAL exponential backoff, then discard at max_attempts
#   * visibility-timeout reclaim of a job whose "worker" died without acking
#   * cancellation
#   * LISTEN/NOTIFY pickup (PgQueue.Notifier) beating a deliberately slow poll
#   * a PgQueue.Chain on a `fifo: true` queue: pgmq grouped-head claiming keeps
#     each partition strictly in insertion order despite producer concurrency
#   * a queue's heartbeat keeping a job claimed for as long as it runs, past
#     its job_timeout, so it runs once
#   * a producer shutting down mid-job: the job's message is visible again at
#     once, as the same attempt, with a NOTIFY on the queue's channel
#
# Runs on STOCK Postgres: installs pgmq from the vendored pure-SQL file
# (`PgQueue.Migration.install_pgmq/1`), so no `CREATE EXTENSION` is required. Run
# from the repo root, against the suite's `pgqueue_test` database unless
# DATABASE_URL names another:
#
#     mix run --no-start scripts/real_producer_e2e.exs
#     DATABASE_URL=ecto://user:pass@host/db mix run --no-start scripts/real_producer_e2e.exs
#
# It creates throwaway pgmq queues, runs, drops them (and their rows in
# worker_logs), and exits non-zero if any check fails. Takes ~15-25s (the
# retry case waits out a real backoff).

{:ok, _} = Application.ensure_all_started(:ecto_sql)

url = System.get_env("DATABASE_URL") || "ecto://postgres:postgres@localhost/pgqueue_test"

defmodule PgQueueValidation.Repo do
  use Ecto.Repo, otp_app: :pgqueue, adapter: Ecto.Adapters.Postgres
end

defmodule PgQueueValidation.Worker do
  @moduledoc false
  use PgQueue.Worker, queue: :pgqueue_validation, max_attempts: 3

  @impl true
  def perform(%PgQueue.Job{args: args}) do
    if args["track"], do: track(+1)

    result =
      case args["outcome"] do
        "cancel" ->
          {:cancel, :requested}

        "error" ->
          {:error, :boom}

        "sleep" ->
          Process.sleep(args["ms"] || 200)
          :ok

        _ ->
          :ok
      end

    if args["track"], do: track(-1)
    result
  end

  # Track concurrent in-flight count so the concurrency check can observe overlap.
  defp track(delta) do
    Agent.update(PgQueueValidation.Inflight, fn %{cur: c, max: m} ->
      cur = c + delta
      %{cur: cur, max: max(m, cur)}
    end)
  end
end

defmodule PgQueueValidation.ChainWorker do
  @moduledoc false
  use PgQueue.Chain, queue: :val_chain, wait: 1, chain: [by: [args: :key]]

  @impl PgQueue.Chain
  def process(%PgQueue.Job{args: %{"label" => label}}) do
    Agent.update(PgQueueValidation.ChainLog, &[label | &1])
    # Stay in flight long enough that unchained execution would overlap.
    Process.sleep(150)
    :ok
  end
end

alias PgQueue.Pgmq
alias PgQueueValidation.ChainWorker
alias PgQueueValidation.Repo
alias PgQueueValidation.Worker

queues = [
  :val_basic,
  :val_concurrency,
  :val_retry,
  :val_reclaim,
  :val_cancel,
  :val_notify,
  :val_chain,
  :val_heartbeat,
  :val_release
]

# Configure the repo through the application env (not start_link opts) so
# `Repo.config/0` reflects it — that is how a real host configures its repo,
# and how PgQueue.Notifier derives its LISTEN connection.
Application.put_env(:pgqueue, PgQueueValidation.Repo, url: url, pool_size: 8, log: false)
{:ok, _} = Repo.start_link()
Application.put_env(:pgqueue, PgQueue, repo: Repo)

PgQueue.Migration.install_pgmq(Repo)

# Start from a clean slate in case a previous run was interrupted; the queues
# are re-provisioned right after. The rows the failing jobs commit to
# worker_logs go too, since the suite reads that table whole (`query`, not
# `query!`: a database the suite never ran on has no such table).
cleanup = fn ->
  for q <- queues, do: Repo.query("SELECT pgmq.drop_queue($1)", [to_string(q)])
  Repo.query("DELETE FROM worker_logs WHERE queue = ANY($1)", [Enum.map(queues, &to_string/1)])
end

cleanup.()

# Provision every queue up front, exactly as `PgQueue.child_specs/0` does in a
# host app — the enqueue path no longer creates queues on demand.
:ignore = PgQueue.Initializer.start_link(queues: queues)

{:ok, _} = Task.Supervisor.start_link(name: PgQueue.TaskSupervisor)
{:ok, _} = Registry.start_link(keys: :unique, name: PgQueue.Registry)
{:ok, _} = Agent.start_link(fn -> {0, 0} end, name: PgQueueValidation.Results)

# LISTEN on the notify-validation queue before anything is inserted on it;
# throttle 0 = a notification per insert. sync_connect + get_state make the
# subscription provably live before the sections below rely on it.
{:ok, notifier} =
  PgQueue.Notifier.start_link(
    queues: [:val_notify],
    throttle_ms: 0,
    sync_connect: true
  )

_ = :sys.get_state(notifier)

check = fn label, ok? ->
  Agent.update(PgQueueValidation.Results, fn {p, f} ->
    if ok?, do: {p + 1, f}, else: {p, f + 1}
  end)

  IO.puts(if(ok?, do: "  \e[32m✓\e[0m ", else: "  \e[31m✗ FAIL:\e[0m ") <> label)
end

wait_until = fn fun, timeout_ms ->
  deadline = System.monotonic_time(:millisecond) + timeout_ms

  reduce = fn reduce ->
    cond do
      fun.() -> :ok
      System.monotonic_time(:millisecond) > deadline -> :timeout
      true -> Process.sleep(100) && reduce.(reduce)
    end
  end

  reduce.(reduce)
end

count = fn queue, status -> Enum.count(Pgmq.archived(queue), &(&1.status == status)) end

with_producer = fn queue, opts, fun ->
  spec = Keyword.merge([queue: queue, concurrency: 1, poll_interval: 200, job_timeout: 30], opts)
  {:ok, pid} = PgQueue.Producer.start_link(spec)

  try do
    fun.()
  after
    GenServer.stop(pid)
  end
end

IO.puts("\n== PgQueue live-producer validation (real connection) ==\n")

try do
  # 1. Basic throughput: producer drains a batch to completion.
  IO.puts("-- basic throughput --")
  q = :val_basic

  for i <- 1..5,
      do: {:ok, _} = PgQueue.insert(Worker.new(%{"outcome" => "ok", "i" => i}, queue: q))

  with_producer.(q, [concurrency: 2], fn ->
    wait_until.(fn -> count.(q, "completed") == 5 end, 10_000)
  end)

  check.(
    "producer runs 5 jobs -> 5 completed, queue drained",
    count.(q, "completed") == 5 and Pgmq.list(q) == []
  )

  # 2. True concurrency: with concurrency 3, jobs overlap in real time.
  IO.puts("-- concurrency --")
  {:ok, _} = Agent.start_link(fn -> %{cur: 0, max: 0} end, name: PgQueueValidation.Inflight)
  q = :val_concurrency

  for i <- 1..6,
      do:
        {:ok, _} =
          PgQueue.insert(
            Worker.new(%{"outcome" => "sleep", "ms" => 400, "track" => true, "i" => i}, queue: q)
          )

  with_producer.(q, [concurrency: 3], fn ->
    wait_until.(fn -> count.(q, "completed") == 6 end, 15_000)
  end)

  observed_max = Agent.get(PgQueueValidation.Inflight, & &1.max)
  check.("concurrency 3 -> observed >= 2 jobs in flight (saw #{observed_max})", observed_max >= 2)

  # 3. Retries with REAL backoff, then discard at max_attempts.
  IO.puts("-- retry with real backoff -> discard (waits out one backoff, ~6-10s) --")
  q = :val_retry
  {:ok, _} = PgQueue.insert(Worker.new(%{"outcome" => "error"}, queue: q, max_attempts: 2))

  with_producer.(q, [concurrency: 1, poll_interval: 200], fn ->
    # attempt 1 fails -> set_vt(backoff); ~6-10s later attempt 2 == max -> discarded.
    wait_until.(fn -> count.(q, "discarded") == 1 end, 30_000)
  end)

  discarded = Enum.find(Pgmq.archived(q), &(&1.status == "discarded"))

  check.(
    "failing job retried over real backoff, then discarded at max_attempts (read_ct 2)",
    discarded != nil and discarded.read_ct == 2 and discarded.meta["reason"] == ":boom"
  )

  # 4. Visibility-timeout reclaim: a claimed-but-never-acked job comes back.
  IO.puts("-- visibility-timeout reclaim --")
  q = :val_reclaim
  {:ok, _} = PgQueue.insert(Worker.new(%{"outcome" => "ok"}, queue: q))
  # Simulate a worker that claimed the job with a 2s visibility timeout then died
  # without deleting/archiving it.
  [_claimed] = Pgmq.read(q, 2, 1)
  check.("claimed job is immediately invisible to another reader", Pgmq.read(q, 2, 1) == [])

  with_producer.(q, [concurrency: 1, poll_interval: 200, job_timeout: 30], fn ->
    wait_until.(fn -> count.(q, "completed") == 1 end, 15_000)
  end)

  check.(
    "job reclaimed after its visibility timeout elapsed, then completed",
    count.(q, "completed") == 1 and Pgmq.list(q) == []
  )

  # 5. Cancellation.
  IO.puts("-- cancellation --")
  q = :val_cancel
  {:ok, _} = PgQueue.insert(Worker.new(%{"outcome" => "cancel"}, queue: q))

  with_producer.(q, [concurrency: 1], fn ->
    wait_until.(fn -> count.(q, "cancelled") == 1 end, 10_000)
  end)

  cancelled = Enum.find(Pgmq.archived(q), &(&1.status == "cancelled"))

  check.(
    "cancel job archived as cancelled with reason",
    cancelled != nil and cancelled.meta["reason"] == ":requested"
  )

  # 6. LISTEN/NOTIFY pickup: with a 10s poll interval, only a notification can
  # get the job started this fast.
  IO.puts("-- LISTEN/NOTIFY pickup (poll interval 10s, must start in ms) --")
  q = :val_notify

  with_producer.(q, [concurrency: 1, poll_interval: 10_000], fn ->
    t0 = System.monotonic_time(:millisecond)
    {:ok, _} = PgQueue.insert(Worker.new(%{"outcome" => "ok"}, queue: q))
    wait_until.(fn -> count.(q, "completed") == 1 end, 8_000)
    elapsed = System.monotonic_time(:millisecond) - t0

    check.(
      "insert picked up via NOTIFY in #{elapsed}ms — no 10s poll wait",
      count.(q, "completed") == 1 and elapsed < 5_000
    )
  end)

  # 7. Chain on a fifo queue: the producer claims via pgmq's grouped-head
  # reads (one in-flight message per partition group), so the 4 same-key jobs
  # run strictly serially while the second group runs alongside — even at
  # concurrency 3 with 150ms of overlap potential per job.
  IO.puts("-- chain ordering on a fifo queue, concurrency-3 producer --")
  q = :val_chain
  {:ok, _} = Agent.start_link(fn -> [] end, name: PgQueueValidation.ChainLog)

  for i <- 1..4,
      do: {:ok, _} = PgQueue.insert(ChainWorker.new(%{"key" => "k", "label" => "c#{i}"}))

  for i <- 1..2,
      do: {:ok, _} = PgQueue.insert(ChainWorker.new(%{"key" => "other", "label" => "d#{i}"}))

  with_producer.(q, [concurrency: 3, poll_interval: 100, fifo: true], fn ->
    wait_until.(fn -> count.(q, "completed") == 6 end, 30_000)
  end)

  chain_order = PgQueueValidation.ChainLog |> Agent.get(& &1) |> Enum.reverse()
  k_order = Enum.filter(chain_order, &String.starts_with?(&1, "c"))
  other_order = Enum.filter(chain_order, &String.starts_with?(&1, "d"))

  check.(
    "each partition ran strictly in insertion order (saw #{inspect(chain_order)})",
    k_order == ["c1", "c2", "c3", "c4"] and other_order == ["d1", "d2"] and
      count.(q, "completed") == 6
  )

  # 8. Heartbeat: a 2 s claim renewed every 500 ms keeps a 5 s job hidden for
  # all of it, so no other claimer takes it, and it runs once.
  IO.puts("-- heartbeat keeps a job claimed past its job_timeout (~5s) --")
  q = :val_heartbeat
  {:ok, %{id: hb_id}} = PgQueue.insert(Worker.new(%{"outcome" => "sleep", "ms" => 5_000}, queue: q))

  with_producer.(q, [job_timeout: 2_000, heartbeat: 500], fn ->
    wait_until.(fn -> match?([%{read_ct: 1}], Pgmq.list(q)) end, 5_000)
    Process.sleep(3_500)

    check.(
      "3.5 s into a job with a 2 s claim, nobody else can claim it",
      Pgmq.read(q, 1, 1) == []
    )

    wait_until.(fn -> count.(q, "completed") == 1 end, 10_000)
  end)

  check.(
    "the job completed on its first and only claim",
    match?([%{msg_id: ^hb_id, read_ct: 1, status: "completed"}], Pgmq.archived(q))
  )

  # 9. Shutdown release: a producer stopped mid-job makes the job's message
  # visible at once, takes back its attempt and notifies the queue, though it
  # was claimed for 10 minutes; another producer then runs it.
  IO.puts("-- a producer shutting down releases its running job --")
  q = :val_release
  {:ok, listener} = Postgrex.Notifications.start_link(Repo.config())
  {:ok, _ref} = Postgrex.Notifications.listen(listener, Pgmq.notify_channel(q))
  {:ok, %{id: rel_id}} = PgQueue.insert(Worker.new(%{"outcome" => "sleep", "ms" => 1_500}, queue: q))
  # The insert's own notification, if pgmq's insert trigger is on.
  receive do: ({:notification, _, _, _, _} -> :ok), after: (500 -> :ok)

  with_producer.(q, [job_timeout: 600_000], fn ->
    wait_until.(fn -> match?([%{read_ct: 1}], Pgmq.list(q)) end, 5_000)
    Process.sleep(300)
  end)

  notified =
    receive do
      {:notification, _, _, channel, _} -> channel == Pgmq.notify_channel(q)
    after
      2_000 -> false
    end

  check.("the queue was notified as the producer shut down", notified)

  [released] = Pgmq.list(q)

  check.(
    "its message is visible again at once, as the same attempt",
    released.msg_id == rel_id and released.read_ct == 0 and
      DateTime.compare(released.vt, DateTime.utc_now()) != :gt
  )

  with_producer.(q, [job_timeout: 600_000], fn ->
    wait_until.(fn -> count.(q, "completed") == 1 end, 5_000)
  end)

  check.(
    "another producer ran it right away, as its first attempt",
    match?([%{msg_id: ^rel_id, read_ct: 1, status: "completed"}], Pgmq.archived(q))
  )
rescue
  e ->
    IO.puts("  \e[31m✗ EXCEPTION:\e[0m " <> Exception.format(:error, e, __STACKTRACE__))
    Agent.update(PgQueueValidation.Results, fn {p, f} -> {p, f + 1} end)
after
  cleanup.()
end

{pass, fail} = Agent.get(PgQueueValidation.Results, & &1)
IO.puts("\n#{pass} passed, #{fail} failed\n")
System.halt(if fail == 0, do: 0, else: 1)

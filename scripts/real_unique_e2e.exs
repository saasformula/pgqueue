# Validates unique jobs against a REAL Postgres connection — the races the
# Ecto SQL sandbox cannot stage, since there every process shares one
# transaction:
#
#   * many inserts of one key at once, alone or inside `insert_all/2`
#     calls: exactly one is enqueued, and the rest name it;
#   * `insert_all/2` calls that take the same keys in opposite orders: the one
#     Postgres rolls back for the deadlock runs again;
#   * an insert that waits on another's uncommitted one names it once that
#     commits (the insert's own snapshot predates it);
#   * an insert that waits on the acknowledgement of the job holding its key:
#     a duplicate of a job archived as one that counts is withdrawn before it
#     commits, and is kept when the acknowledgement rolls back or records an
#     outcome that does not count;
#   * `Pgmq.create/1`, as every boot runs it, outlasting the repo's query
#     timeout while the queue's tables are locked, as by a long index build,
#     and leaving alone a queue whose index is being built concurrently;
#   * `PgQueue.Migration.up/1` and `up_unique_indexes/1` with
#     `concurrently: true`, run as real migrations, and `Pgmq.create/1`
#     rebuilding the invalid index a failed concurrent build leaves.
#
# Run from the repo root, against the suite's `pgqueue_test` database unless
# DATABASE_URL names another:
#
#     mix run --no-start scripts/real_unique_e2e.exs
#     DATABASE_URL=ecto://user:pass@host/db mix run --no-start scripts/real_unique_e2e.exs
#
# It creates throwaway queues and a migrations table of its own, drops them
# before and after a run, and exits non-zero if any check fails.

{:ok, _} = Application.ensure_all_started(:ecto_sql)

url = System.get_env("DATABASE_URL") || "ecto://postgres:postgres@localhost/pgqueue_test"

defmodule UniqueE2E.Repo do
  use Ecto.Repo, otp_app: :pgqueue, adapter: Ecto.Adapters.Postgres
end

defmodule UniqueE2E.IncompleteWorker do
  @moduledoc false
  use PgQueue.Worker, queue: :unique_e2e, unique: [period: :infinity, states: :incomplete]

  @impl true
  def perform(_job), do: :ok
end

defmodule UniqueE2E.SuccessfulWorker do
  @moduledoc false
  use PgQueue.Worker, queue: :unique_e2e, unique: true

  @impl true
  def perform(_job), do: :ok
end

defmodule UniqueE2E.Migrations.Up do
  use Ecto.Migration

  def up, do: PgQueue.Migration.up(queues: [:unique_e2e_migrated])
  def down, do: :ok
end

defmodule UniqueE2E.Migrations.Concurrently do
  use Ecto.Migration

  @disable_ddl_transaction true
  @disable_migration_lock true

  def up do
    PgQueue.Migration.up_unique_indexes(queues: [:unique_e2e_migrated], concurrently: true)
  end

  def down, do: :ok
end

alias PgQueue.Pgmq
alias UniqueE2E.IncompleteWorker
alias UniqueE2E.Repo
alias UniqueE2E.SuccessfulWorker

queues = [:unique_e2e, :unique_e2e_migrated]
migrations_table = "unique_e2e_migrations"

Application.put_env(:pgqueue, Repo,
  url: url,
  pool_size: 16,
  log: false,
  migration_source: migrations_table
)

{:ok, _} = Repo.start_link()
Application.put_env(:pgqueue, PgQueue, repo: Repo)

PgQueue.Migration.install_pgmq(Repo)

cleanup = fn ->
  for q <- queues, do: Repo.query("SELECT pgmq.drop_queue($1)", [to_string(q)])
  Repo.query("DROP TABLE IF EXISTS #{migrations_table}")
end

cleanup.()
:ok = Pgmq.create(:unique_e2e)

{:ok, _} = Agent.start_link(fn -> {0, 0} end, name: UniqueE2E.Results)

check = fn label, ok? ->
  Agent.update(UniqueE2E.Results, fn {p, f} -> if ok?, do: {p + 1, f}, else: {p, f + 1} end)
  IO.puts(if(ok?, do: "  \e[32m✓\e[0m ", else: "  \e[31m✗ FAIL:\e[0m ") <> label)
end

insert = fn job -> PgQueue.Testing.with_testing_mode(:manual, fn -> PgQueue.insert(job) end) end

# Empties the queue and its archive: an archived job holds its key too.
reset = fn -> Repo.query!("TRUNCATE pgmq.q_unique_e2e, pgmq.a_unique_e2e") end

# Waits (up to 5 s) until a backend blocks on a lock while running an insert
# of a unique job, i.e. until the insert under test is waiting on the
# transaction the script holds open.
await_blocked_insert = fn ->
  Enum.reduce_while(1..500, false, fn _, _ ->
    %{rows: [[count]]} =
      Repo.query!(
        "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() " <>
          "AND pid <> pg_backend_pid() AND wait_event_type = 'Lock' " <>
          "AND query LIKE '%ON CONFLICT%'"
      )

    if count > 0 do
      {:halt, true}
    else
      Process.sleep(10)
      {:cont, false}
    end
  end)
end

# Holds `fun` in an open transaction until told to commit or roll back.
hold = fn fun ->
  parent = self()

  task =
    Task.async(fn ->
      Repo.transact(fn ->
        result = fun.()
        send(parent, {:held, self()})

        receive do
          :commit -> {:ok, result}
          :rollback -> {:error, :rolled_back}
        end
      end)
    end)

  receive do
    {:held, pid} when pid == task.pid -> task
  after
    5_000 -> raise "the held transaction never started"
  end
end

IO.puts("\n== Unique jobs (real connection) ==\n")

try do
  IO.puts("-- many inserts of one key at once --")

  for worker <- [IncompleteWorker, SuccessfulWorker] do
    reset.()

    tasks =
      for _ <- 1..12 do
        Task.async(fn ->
          receive do
            :go -> insert.(worker.new(%{"account" => 1}))
          end
        end)
      end

    Enum.each(tasks, &send(&1.pid, :go))
    results = Enum.map(tasks, &Task.await(&1, 15_000))

    {winners, losers} = Enum.split_with(results, fn {:ok, job} -> not job.conflict? end)
    winner_ids = Enum.map(winners, fn {:ok, job} -> job.id end)

    check.(
      "#{inspect(worker)}: one of 12 is enqueued, and every other names it",
      match?([_], winner_ids) and Enum.all?(losers, fn {:ok, job} -> job.id in winner_ids end) and
        Enum.map(Pgmq.list(:unique_e2e), & &1.msg_id) == winner_ids
    )
  end

  IO.puts("\n-- insert_all/2 calls racing for one key --")

  reset.()

  tasks =
    for n <- 1..6 do
      Task.async(fn ->
        receive do
          :go ->
            PgQueue.Testing.with_testing_mode(:manual, fn ->
              PgQueue.insert_all([
                IncompleteWorker.new(%{"plain" => n}, unique: false),
                SuccessfulWorker.new(%{"account" => 1}),
                IncompleteWorker.new(%{"plain" => n}, unique: false)
              ])
            end)
        end
      end)
    end

  Enum.each(tasks, &send(&1.pid, :go))
  uniques = Enum.map(tasks, &Enum.at(Task.await(&1, 15_000), 1))
  {winners, losers} = Enum.split_with(uniques, &(not &1.conflict?))
  winner_ids = Enum.map(winners, & &1.id)

  check.(
    "six insert_all/2 calls: one enqueues the unique job, the rest name it, all plain jobs go in",
    match?([_], winner_ids) and Enum.all?(losers, &(&1.id in winner_ids)) and
      length(Pgmq.list(:unique_e2e)) == 1 + 6 * 2
  )

  IO.puts("\n-- insert_all/2 calls taking the same keys in opposite orders --")

  reset.()
  accounts = Enum.to_list(1..200)

  deadlocks = fn ->
    Repo.query!("SELECT deadlocks FROM pg_stat_database WHERE datname = current_database()").rows
  end

  deadlocks_before = deadlocks.()

  tasks =
    for order <- [accounts, Enum.reverse(accounts)] do
      Task.async(fn ->
        PgQueue.Testing.with_testing_mode(:manual, fn ->
          PgQueue.insert_all(Enum.map(order, &IncompleteWorker.new(%{"account" => &1})))
        end)
      end)
    end

  results = Enum.map(tasks, &Task.await(&1, 30_000))
  # A backend reports its statistics up to a second late.
  Process.sleep(1_100)

  check.("the two calls deadlocked", deadlocks.() != deadlocks_before)

  check.(
    "both return: each job is enqueued once, and its duplicate names it",
    results |> List.flatten() |> Enum.reject(& &1.conflict?) |> length() == 200 and
      results |> List.flatten() |> Enum.map(& &1.id) |> Enum.uniq() |> length() == 200 and
      length(Pgmq.list(:unique_e2e)) == 200
  )

  IO.puts("\n-- an insert waiting on an uncommitted one --")

  for worker <- [IncompleteWorker, SuccessfulWorker] do
    reset.()
    holder = hold.(fn -> insert.(worker.new(%{"n" => 1})) end)
    waiter = Task.async(fn -> insert.(worker.new(%{"n" => 1})) end)
    blocked? = await_blocked_insert.()

    send(holder.pid, :commit)
    {:ok, {:ok, %{id: first}}} = Task.await(holder)
    {:ok, waited} = Task.await(waiter)

    check.(
      "#{inspect(worker)}: blocks, then names the job committed after its snapshot",
      blocked? and waited.conflict? and waited.id == first and
        Enum.map(Pgmq.list(:unique_e2e), & &1.msg_id) == [first]
    )
  end

  IO.puts("\n-- an insert waiting on the acknowledgement of the job holding its key --")

  race = fn worker, status, finish ->
    reset.()
    {:ok, %{id: holder_id, conflict?: false}} = insert.(worker.new(%{"n" => 1}))
    [_] = Pgmq.read(:unique_e2e, 60, 1)

    ack = hold.(fn -> Pgmq.archive(:unique_e2e, holder_id, status) end)
    waiter = Task.async(fn -> insert.(worker.new(%{"n" => 1})) end)
    blocked? = await_blocked_insert.()

    send(ack.pid, finish)
    Task.await(ack)
    {:ok, waited} = Task.await(waiter)
    {blocked?, holder_id, waited, Enum.map(Pgmq.list(:unique_e2e), & &1.msg_id)}
  end

  {blocked?, holder_id, waited, queued} = race.(SuccessfulWorker, "completed", :commit)

  check.(
    "archived completed: the duplicate is withdrawn and names the finished job",
    blocked? and waited.conflict? and waited.id == holder_id and queued == []
  )

  {blocked?, _holder_id, waited, queued} = race.(SuccessfulWorker, "discarded", :commit)

  check.(
    "archived discarded, which states: :successful does not count: the job is enqueued",
    blocked? and not waited.conflict? and queued == [waited.id]
  )

  {blocked?, _holder_id, waited, queued} = race.(IncompleteWorker, "completed", :commit)

  check.(
    "states: :incomplete: the job is enqueued once the holder is archived",
    blocked? and not waited.conflict? and queued == [waited.id]
  )

  {blocked?, holder_id, waited, queued} = race.(SuccessfulWorker, "completed", :rollback)

  check.(
    "the acknowledgement rolls back: the insert names the job still queued",
    blocked? and waited.conflict? and waited.id == holder_id and queued == [holder_id]
  )

  IO.puts("\n-- creating a queue takes longer than the query timeout --")

  {:ok, impatient} = Repo.start_link(name: nil, pool_size: 1, timeout: 100)
  Repo.query!("DROP INDEX pgmq.a_unique_e2e_unique_idx")
  build = hold.(fn -> Repo.query!("LOCK TABLE pgmq.a_unique_e2e IN SHARE ROW EXCLUSIVE MODE") end)

  boot =
    Task.async(fn ->
      Repo.put_dynamic_repo(impatient)

      try do
        Pgmq.create(:unique_e2e)
      rescue
        error in [DBConnection.ConnectionError, Postgrex.Error] -> error
      end
    end)

  waited? = Task.yield(boot, 500) == nil
  send(build.pid, :commit)
  Task.await(build)
  check.("Pgmq.create/1 waits past the repo's timeout", waited? and Task.await(boot) == :ok)

  IO.puts("\n-- creating a queue whose index is being built concurrently --")

  # An open transaction that wrote to a table keeps a concurrent build on it
  # from finishing.
  for table <- ["q_unique_e2e", "a_unique_e2e"] do
    index = table <> "_unique_idx"
    Repo.query!("DROP INDEX pgmq.#{index}")
    writer = hold.(fn -> Repo.query!("LOCK TABLE pgmq.#{table} IN ROW EXCLUSIVE MODE") end)

    sql =
      Enum.find(Pgmq.unique_indexes_sql(:unique_e2e, concurrently: true), &(&1 =~ index))

    build = Task.async(fn -> Repo.query!(sql, [], timeout: :infinity) end)

    building? =
      Enum.any?(1..500, fn _ ->
        Process.sleep(10)

        Repo.query!("SELECT 1 FROM pg_index WHERE indexrelid = to_regclass($1)", [
          "pgmq." <> index
        ]).num_rows ==
          1
      end)

    boot = Task.async(fn -> Pgmq.create(:unique_e2e) end)
    booted? = Task.yield(boot, 1_000) == {:ok, :ok}
    send_job = Task.async(fn -> Pgmq.send(:unique_e2e, %{}) end)
    sent? = match?({:ok, {:ok, _id}}, Task.yield(send_job, 1_000))
    still_building? = Task.yield(build, 0) == nil

    send(writer.pid, :commit)
    Task.await(writer)
    Task.await(build, 15_000)

    %{rows: [[valid?]]} =
      Repo.query!("SELECT indisvalid FROM pg_index WHERE indexrelid = to_regclass($1)", [
        "pgmq." <> index
      ])

    check.(
      "#{index}: a boot returns at once, sends go on, and the build finishes",
      building? and booted? and sent? and still_building? and valid?
    )
  end

  IO.puts("\n-- migrations --")

  index_state = fn ->
    Repo.query!(
      "SELECT c.relname, i.indisvalid FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid " <>
        "JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = 'pgmq' " <>
        "AND c.relname LIKE '%unique_e2e_migrated_unique_idx' ORDER BY c.relname"
    ).rows
  end

  Ecto.Migrator.up(Repo, 1, UniqueE2E.Migrations.Up, log: false)

  check.(
    "Migration.up/1 creates a queue with both indexes",
    index_state.() == [
      ["a_unique_e2e_migrated_unique_idx", true],
      ["q_unique_e2e_migrated_unique_idx", true]
    ]
  )

  Repo.query!("DROP INDEX pgmq.q_unique_e2e_migrated_unique_idx")
  Repo.query!("DROP INDEX pgmq.a_unique_e2e_migrated_unique_idx")
  Ecto.Migrator.up(Repo, 2, UniqueE2E.Migrations.Concurrently, log: false)

  check.(
    "Migration.up_unique_indexes/1 builds them concurrently, valid",
    index_state.() == [
      ["a_unique_e2e_migrated_unique_idx", true],
      ["q_unique_e2e_migrated_unique_idx", true]
    ]
  )

  # Two messages with one key make the build fail.
  Repo.query!("DROP INDEX pgmq.q_unique_e2e_migrated_unique_idx")

  Repo.query!(
    "INSERT INTO pgmq.q_unique_e2e_migrated (vt, headers) " <>
      "SELECT now(), '{\"x-pgqueue-unique\": \"#{PgQueue.Unique.uuid_v8("k")}\"}' FROM generate_series(1, 2)"
  )

  [build_queue_index, _archive] =
    Pgmq.unique_indexes_sql(:unique_e2e_migrated, concurrently: true)

  {:error, _unique_violation} = Repo.query(build_queue_index)
  Repo.query!("DELETE FROM pgmq.q_unique_e2e_migrated")
  left_invalid? = ["q_unique_e2e_migrated_unique_idx", false] in index_state.()
  :ok = Pgmq.create(:unique_e2e_migrated)

  check.(
    "Pgmq.create/1 rebuilds the invalid index of a failed concurrent build",
    left_invalid? and Enum.all?(index_state.(), fn [_name, valid?] -> valid? end)
  )

  {:ok, first} = insert.(IncompleteWorker.new(%{"n" => 1}, queue: :unique_e2e_migrated))
  {:ok, second} = insert.(IncompleteWorker.new(%{"n" => 1}, queue: :unique_e2e_migrated))

  check.(
    "a unique job on the migrated queue is enqueued once",
    not first.conflict? and second.conflict? and second.id == first.id
  )
rescue
  e ->
    IO.puts("  \e[31m✗ EXCEPTION:\e[0m " <> Exception.format(:error, e, __STACKTRACE__))
    Agent.update(UniqueE2E.Results, fn {p, f} -> {p, f + 1} end)
after
  cleanup.()
end

{pass, fail} = Agent.get(UniqueE2E.Results, & &1)
IO.puts("\n#{pass} passed, #{fail} failed\n")
System.halt(if fail == 0, do: 0, else: 1)

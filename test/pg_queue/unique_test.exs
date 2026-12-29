defmodule PgQueue.UniqueTest.Outcome do
  @moduledoc false

  # The worker result a test asks for through the job's args (default `:ok`).
  def of(%PgQueue.Job{args: args}) do
    case Map.get(args, "outcome", "ok") do
      "ok" -> :ok
      "cancel" -> {:cancel, :stop}
      "discard" -> {:discard, :drop}
      "error" -> {:error, :boom}
      "snooze" -> {:snooze, 60}
    end
  end
end

defmodule PgQueue.UniqueTest.IncompleteWorker do
  @moduledoc false
  use PgQueue.Worker,
    queue: :uniques,
    max_attempts: 2,
    unique: [period: :infinity, states: :incomplete]

  @impl true
  def perform(job), do: PgQueue.UniqueTest.Outcome.of(job)
end

defmodule PgQueue.UniqueTest.SuccessfulWorker do
  @moduledoc false
  use PgQueue.Worker, queue: :uniques, max_attempts: 1, unique: true

  @impl true
  def perform(job), do: PgQueue.UniqueTest.Outcome.of(job)
end

defmodule PgQueue.UniqueTest.AllWorker do
  @moduledoc false
  use PgQueue.Worker, queue: :uniques, max_attempts: 1, unique: [states: :all, period: :infinity]

  @impl true
  def perform(job), do: PgQueue.UniqueTest.Outcome.of(job)
end

defmodule PgQueue.UniqueTest.PeriodWorker do
  @moduledoc false
  use PgQueue.Worker, queue: :uniques, max_attempts: 1, unique: [period: {1, :minute}]

  @impl true
  def perform(job), do: PgQueue.UniqueTest.Outcome.of(job)
end

defmodule PgQueue.UniqueTest.KeysWorker do
  @moduledoc false
  use PgQueue.Worker,
    queue: :uniques,
    max_attempts: 1,
    unique: [period: :infinity, keys: [:attempt_id]]

  @impl true
  def perform(job), do: PgQueue.UniqueTest.Outcome.of(job)
end

defmodule PgQueue.UniqueTest.DeleteWorker do
  @moduledoc false
  use PgQueue.Worker,
    queue: :uniques,
    max_attempts: 1,
    ack: :delete,
    unique: [period: :infinity, states: :incomplete]

  @impl true
  def perform(job), do: PgQueue.UniqueTest.Outcome.of(job)
end

defmodule PgQueue.UniqueTest.PlainWorker do
  @moduledoc false
  use PgQueue.Worker, queue: :uniques, max_attempts: 1

  @impl true
  def perform(job), do: PgQueue.UniqueTest.Outcome.of(job)
end

defmodule PgQueue.UniqueTest.InlineWorker do
  @moduledoc false
  use PgQueue.Worker, queue: :uniques, unique: true

  @impl true
  def perform(job) do
    send(:pg_queue_unique_test, {:performed, job.args})
    :ok
  end
end

defmodule PgQueue.UniqueTest do
  @moduledoc """
  Covers unique jobs: the options, checked as a worker compiles and as
  `new/2` builds a job; a key that depends only on the fields it covers; and
  the insert, which names the job holding the key instead of enqueuing a
  duplicate — a queued job in any state, or a finished one its options count
  within their period. Races between concurrent inserts and acknowledgements
  need committed transactions, which the sandbox cannot give:
  `scripts/real_unique_e2e.exs` covers those.
  """
  use PgQueue.QueueCase, async: false

  @moduletag :capture_log

  import PgQueue.Testing, only: [with_testing_mode: 2]

  alias PgQueue.Job
  alias PgQueue.Pgmq
  alias PgQueue.Unique
  alias PgQueue.UniqueTest.AllWorker
  alias PgQueue.UniqueTest.DeleteWorker
  alias PgQueue.UniqueTest.IncompleteWorker
  alias PgQueue.UniqueTest.InlineWorker
  alias PgQueue.UniqueTest.KeysWorker
  alias PgQueue.UniqueTest.PeriodWorker
  alias PgQueue.UniqueTest.PlainWorker
  alias PgQueue.UniqueTest.SuccessfulWorker

  @queue :uniques
  # What an explicit `states:` list must name: a queued job always counts.
  @queued_states [:scheduled, :available, :executing, :retryable]

  setup do
    Pgmq.create(@queue)
    :ok
  end

  defp enqueue(job), do: with_testing_mode(:manual, fn -> PgQueue.insert(job) end)

  defp queued_ids, do: Enum.map(Pgmq.list(@queue), & &1.msg_id)

  describe "unique options" do
    test "true is every default with an infinite period" do
      assert Unique.normalize!(true) == %{
               fields: [:worker, :args],
               keys: [],
               period: :infinity,
               finished: ["completed"]
             }
    end

    test "a keyword list fills in Oban's defaults" do
      assert Unique.normalize!(states: :incomplete) == %{
               fields: [:worker, :args],
               keys: [],
               period: 60,
               finished: []
             }
    end

    test "false and nil are not unique" do
      assert Unique.normalize!(false) == nil
      assert Unique.normalize!(nil) == nil
    end

    test "states name the outcomes of the finished jobs that count" do
      assert %{finished: []} = Unique.normalize!(states: :incomplete)
      assert %{finished: ["completed"]} = Unique.normalize!(states: :successful)

      assert %{finished: ["completed", "cancelled", "discarded"]} =
               Unique.normalize!(states: :all)

      queued = [:scheduled, :available, :executing, :retryable]

      assert %{finished: ["discarded"]} =
               Unique.normalize!(states: [:suspended, :discarded | queued])
    end

    test "a period is seconds, {amount, unit} or :infinity" do
      assert %{period: 30} = Unique.normalize!(period: 30)
      assert %{period: 7_200} = Unique.normalize!(period: {2, :hours})
      assert %{period: 604_800} = Unique.normalize!(period: {1, :week})
      assert %{period: :infinity} = Unique.normalize!(period: :infinity)
    end

    test "fields leave out :queue, which a queue's own tables scope, and keys become strings" do
      assert %{fields: []} = Unique.normalize!(fields: [:queue])

      assert %{fields: [:worker, :metadata], keys: ["account_id"]} =
               Unique.normalize!(fields: [:metadata, :worker], keys: [:account_id, "account_id"])
    end

    test "invalid options raise" do
      for opts <- [
            [],
            [unknown: 1],
            [states: :scheduled],
            [states: [:completed]],
            [states: [:available, :scheduled, :executing, :retryable, :exploded]],
            [period: 0],
            [period: {1, :fortnight}],
            [timestamp: :scheduled_at],
            [fields: [:worker], keys: [:id]],
            [fields: [:args, :tenant]],
            [fields: [:args, :meta]],
            [fields: []],
            :yes
          ] do
        assert_raise ArgumentError, ~r/^PgQueue: unique /, fn -> Unique.normalize!(opts) end
      end
    end

    test "states that count completed jobs need completed jobs to be archived" do
      for ack <- [:delete, :ignore],
          states <- [:successful, :all, @queued_states ++ [:completed]] do
        assert_raise ArgumentError, ~r/need ack: :archive/, fn ->
          Unique.normalize!([states: states], ack)
        end
      end

      for ack <- [:delete, :ignore] do
        assert %{finished: []} = Unique.normalize!([states: :incomplete], ack)

        # Cancelled and discarded jobs are archived whatever their ack.
        assert %{finished: ["cancelled", "discarded"]} =
                 Unique.normalize!([states: @queued_states ++ [:cancelled, :discarded]], ack)
      end
    end
  end

  describe "a worker's unique option" do
    test "goes with every job it builds, unless new/2 replaces it" do
      assert %Job{unique: %{period: :infinity, finished: []}} = IncompleteWorker.new(%{})
      assert %Job{unique: nil} = IncompleteWorker.new(%{}, unique: false)

      assert %Job{unique: %{period: 60, finished: ["completed"]}} =
               IncompleteWorker.new(%{}, unique: [period: 60])

      assert %Job{unique: nil} = PlainWorker.new(%{})
      assert %Job{unique: %{period: :infinity}} = PlainWorker.new(%{}, unique: true)
    end

    test "is checked against the job's acknowledgement" do
      assert_raise ArgumentError, ~r/need ack: :archive/, fn ->
        SuccessfulWorker.new(%{}, ack: :delete)
      end

      assert %Job{ack: :delete} =
               SuccessfulWorker.new(%{}, ack: :delete, unique: [states: :incomplete])

      assert_raise ArgumentError, ~r/need ack: :archive/, fn ->
        DeleteWorker.new(%{}, unique: true)
      end

      assert_raise ArgumentError, ~r/ack: :ignore/, fn ->
        SuccessfulWorker.new(%{}, ack: :ignore)
      end
    end

    test "is checked as the worker compiles" do
      assert_raise ArgumentError, ~r/need ack: :archive/, fn ->
        Code.compile_string("""
        defmodule PgQueue.UniqueTest.Invalid do
          use PgQueue.Worker, queue: :uniques, ack: :delete, unique: true
          def perform(_job), do: :ok
        end
        """)
      end
    end

    test "is checked again by insert/2 for a job changed after new/2" do
      job = %{SuccessfulWorker.new(%{}) | ack: :delete}
      assert_raise ArgumentError, ~r/need ack: :archive/, fn -> enqueue(job) end
    end
  end

  describe "key/1" do
    test "is the same for equal args, whatever their order and key types" do
      key = Unique.key(SuccessfulWorker.new(%{"b" => 2, "a" => %{"y" => [1, 2], "x" => nil}}))

      assert key == Unique.key(SuccessfulWorker.new(%{a: %{x: nil, y: [1, 2]}, b: 2}))
      assert key =~ ~r/\A[0-9a-f]{8}-[0-9a-f]{4}-8[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}\z/
    end

    test "changes with the args and the worker, and with the metadata only when it covers it" do
      key = Unique.key(SuccessfulWorker.new(%{id: 1}))

      refute key == Unique.key(SuccessfulWorker.new(%{id: 2}))
      refute key == Unique.key(SuccessfulWorker.new(%{id: 1}, unique: [fields: [:worker]]))
      refute key == Unique.key(AllWorker.new(%{id: 1}))
      assert key == Unique.key(SuccessfulWorker.new(%{id: 1}, metadata: %{trace: "a"}))

      covered = [unique: [fields: [:worker, :args, :metadata]]]

      refute Unique.key(SuccessfulWorker.new(%{id: 1}, [metadata: %{trace: "a"}] ++ covered)) ==
               Unique.key(SuccessfulWorker.new(%{id: 1}, [metadata: %{trace: "b"}] ++ covered))
    end

    test "covers only the args in :keys, and tells a missing one apart" do
      key = Unique.key(KeysWorker.new(%{attempt_id: 7, note: "a"}))

      assert key == Unique.key(KeysWorker.new(%{"attempt_id" => 7, "note" => "b"}))
      refute key == Unique.key(KeysWorker.new(%{attempt_id: 8, note: "a"}))
      refute key == Unique.key(KeysWorker.new(%{note: "a"}))
    end

    test "is stable: a job already queued under a key keeps it across releases" do
      job = %Job{
        queue: :uniques,
        worker: "Elixir.Some.Worker",
        args: %{"id" => 1, "tags" => ["a", "b"], "at" => %{"z" => 1.5, "a" => nil}},
        max_attempts: 1,
        unique: Unique.normalize!(true)
      }

      # The UUIDv8 made from the SHA-256 of
      # {"args":{"at":{"a":null,"z":1.5},"id":1,"tags":["a","b"]},"worker":"Elixir.Some.Worker"}
      assert Unique.key(job) == "70382643-9913-8b3b-8f1e-a924f6c7620a"
      assert Unique.key(%{job | worker: Some.Worker}) == Unique.key(job)

      # Of {"meta":{"trace":"a"},"worker":"Elixir.Some.Worker"}: a key names
      # the metadata as the message does.
      unique = Unique.normalize!(fields: [:worker, :metadata])
      job = %{job | metadata: %{"trace" => "a"}, unique: unique}
      assert Unique.key(job) == "9d4a4066-129e-8d2e-aeeb-16d9046a08ad"
    end
  end

  describe "uuid_v8/1" do
    test "gives the UUID of RFC 9562's name-based SHA-256 example" do
      # Appendix B.2: the DNS namespace, then the name.
      namespace = Base.decode16!("6ba7b8109dad11d180b400c04fd430c8", case: :lower)

      assert Unique.uuid_v8([namespace, "www.example.com"]) ==
               Ecto.UUID.dump!("5c146b14-3c52-8afd-938a-375d0df1fbf6")
    end
  end

  describe "insert/2 of a unique job" do
    test "names the queued job holding the key instead of enqueuing a duplicate" do
      {:ok, %Job{id: id, conflict?: false}} = enqueue(IncompleteWorker.new(%{account: 1}))

      assert {:ok, %Job{id: ^id, conflict?: true}} = enqueue(IncompleteWorker.new(%{account: 1}))

      assert {:ok, %Job{id: other, conflict?: false}} =
               enqueue(IncompleteWorker.new(%{account: 2}))

      assert queued_ids() == [id, other]
    end

    test "carries its key in the message's headers" do
      job = IncompleteWorker.new(%{account: 1})
      {:ok, _job} = enqueue(job)

      assert [%{headers: %{"x-pgqueue-unique" => key}}] = Pgmq.list(@queue)
      assert key == Unique.key(job)
    end

    test "has its key indexed as a uuid" do
      assert %{rows: [[queue_index], [archive_index]]} =
               TestRepo.query!(
                 "SELECT indexdef FROM pg_indexes WHERE schemaname = 'pgmq' AND indexname IN " <>
                   "('q_uniques_unique_idx', 'a_uniques_unique_idx') ORDER BY indexname DESC"
               )

      assert queue_index =~ "::uuid"
      assert archive_index =~ "::uuid"
    end

    test "leaves a job that is not unique alone" do
      {:ok, %{id: a}} = enqueue(PlainWorker.new(%{account: 1}))
      {:ok, %{id: b}} = enqueue(PlainWorker.new(%{account: 1}))
      {:ok, %{id: c}} = enqueue(IncompleteWorker.new(%{account: 1}, unique: false))

      assert [%{msg_id: ^a, headers: nil}, %{msg_id: ^b, headers: nil}, %{msg_id: ^c}] =
               Pgmq.list(@queue)
    end

    test "counts a scheduled job" do
      {:ok, %{id: id}} = enqueue(IncompleteWorker.new(%{n: 1}, schedule_in: 3_600))

      assert {:ok, %{id: ^id, conflict?: true}} = enqueue(IncompleteWorker.new(%{n: 1}))
    end

    test "counts a running job" do
      {:ok, %{id: id}} = enqueue(IncompleteWorker.new(%{n: 1}))
      assert [%{msg_id: ^id}] = Pgmq.read(@queue, 60, 10)

      assert {:ok, %{id: ^id, conflict?: true}} = enqueue(IncompleteWorker.new(%{n: 1}))
    end

    test "counts a job waiting to retry" do
      {:ok, %{id: id}} = enqueue(IncompleteWorker.new(%{outcome: "error"}))
      assert %{retried: 1} = PgQueue.drain_queue(@queue)

      assert {:ok, %{id: ^id, conflict?: true}} =
               enqueue(IncompleteWorker.new(%{outcome: "error"}))
    end

    test "counts a snoozed job" do
      {:ok, %{id: id}} = enqueue(IncompleteWorker.new(%{outcome: "snooze"}))
      assert %{snoozed: 1} = PgQueue.drain_queue(@queue)

      assert {:ok, %{id: ^id, conflict?: true}} =
               enqueue(IncompleteWorker.new(%{outcome: "snooze"}))
    end

    test "counts a queued job however old, whatever its period" do
      {:ok, %{id: id}} = enqueue(PeriodWorker.new(%{n: 1}))
      TestRepo.query!("UPDATE pgmq.q_uniques SET enqueued_at = enqueued_at - interval '1 day'")

      assert {:ok, %{id: ^id, conflict?: true}} = enqueue(PeriodWorker.new(%{n: 1}))
    end

    test "lets the key go once its job finished, under states: :incomplete" do
      {:ok, %{id: first}} = enqueue(IncompleteWorker.new(%{n: 1}))
      assert %{completed: 1} = PgQueue.drain_queue(@queue)

      assert {:ok, %{id: second, conflict?: false}} = enqueue(IncompleteWorker.new(%{n: 1}))
      refute second == first
    end

    test "says a job that conflicted before is enqueued, once it is" do
      {:ok, _holder} = enqueue(IncompleteWorker.new(%{n: 1}))
      {:ok, %{conflict?: true} = job} = enqueue(IncompleteWorker.new(%{n: 1}))
      assert %{completed: 1} = PgQueue.drain_queue(@queue)

      assert {:ok, %{id: id, conflict?: false}} = enqueue(job)
      assert queued_ids() == [id]

      # Sent in a batch, too, as a job that is no longer unique.
      assert [%{conflict?: false}, %{conflict?: false}] =
               with_testing_mode(:manual, fn ->
                 PgQueue.insert_all(List.duplicate(%{job | unique: nil}, 2))
               end)
    end

    test "counts a completed job by default, but not a cancelled or discarded one" do
      {:ok, %{id: completed}} = enqueue(SuccessfulWorker.new(%{outcome: "ok"}))
      {:ok, _job} = enqueue(SuccessfulWorker.new(%{outcome: "cancel"}))
      {:ok, _job} = enqueue(SuccessfulWorker.new(%{outcome: "discard"}))
      assert %{completed: 1, cancelled: 1, discarded: 1} = PgQueue.drain_queue(@queue)

      assert {:ok, %{id: ^completed, conflict?: true}} =
               enqueue(SuccessfulWorker.new(%{outcome: "ok"}))

      assert {:ok, %{conflict?: false}} = enqueue(SuccessfulWorker.new(%{outcome: "cancel"}))
      assert {:ok, %{conflict?: false}} = enqueue(SuccessfulWorker.new(%{outcome: "discard"}))
    end

    test "counts every finished job under states: :all" do
      for outcome <- ["ok", "cancel", "discard"] do
        {:ok, %{id: id}} = enqueue(AllWorker.new(%{outcome: outcome}))
        PgQueue.drain_queue(@queue)

        assert {:ok, %{id: ^id, conflict?: true}} = enqueue(AllWorker.new(%{outcome: outcome}))
      end
    end

    test "counts a finished job only within its period" do
      {:ok, %{id: id}} = enqueue(PeriodWorker.new(%{n: 1}))
      assert %{completed: 1} = PgQueue.drain_queue(@queue)
      assert {:ok, %{id: ^id, conflict?: true}} = enqueue(PeriodWorker.new(%{n: 1}))

      TestRepo.query!(
        "UPDATE pgmq.a_uniques SET enqueued_at = enqueued_at - interval '61 seconds'"
      )

      assert {:ok, %{conflict?: false}} = enqueue(PeriodWorker.new(%{n: 1}))
    end

    test "counts an archived job that has no outcome" do
      {:ok, %{id: id}} = enqueue(SuccessfulWorker.new(%{outcome: "discard"}))
      assert %{discarded: 1} = PgQueue.drain_queue(@queue)

      # As when pgmq.archive is called directly.
      TestRepo.query!("UPDATE pgmq.a_uniques SET message = message - '__pgqueue_status'")

      assert {:ok, %{id: ^id, conflict?: true}} =
               enqueue(SuccessfulWorker.new(%{outcome: "discard"}))
    end

    test "names the queued job when a finished one holds the key too" do
      {:ok, %{id: finished}} = enqueue(SuccessfulWorker.new(%{n: 1}))
      assert %{completed: 1} = PgQueue.drain_queue(@queue)

      {:ok, %{id: queued, conflict?: false}} =
        enqueue(SuccessfulWorker.new(%{n: 1}, unique: [period: :infinity, states: :incomplete]))

      refute queued == finished
      assert {:ok, %{id: ^queued, conflict?: true}} = enqueue(SuccessfulWorker.new(%{n: 1}))
    end

    test "of a job deleted when it finishes frees the key with it" do
      {:ok, %{id: id}} = enqueue(DeleteWorker.new(%{n: 1}))
      assert {:ok, %{id: ^id, conflict?: true}} = enqueue(DeleteWorker.new(%{n: 1}))

      assert %{completed: 1} = PgQueue.drain_queue(@queue)
      assert Pgmq.archived(@queue) == []
      assert {:ok, %{conflict?: false}} = enqueue(DeleteWorker.new(%{n: 1}))
    end

    test "of a discarded job under ack: :delete stays in the archive, holding the key" do
      unique = [period: :infinity, states: @queued_states ++ [:discarded]]
      {:ok, %{id: id}} = enqueue(DeleteWorker.new(%{outcome: "discard"}, unique: unique))

      assert %{discarded: 1} = PgQueue.drain_queue(@queue)
      assert [%{msg_id: ^id}] = Pgmq.archived(@queue)

      assert {:ok, %{id: ^id, conflict?: true}} =
               enqueue(DeleteWorker.new(%{outcome: "discard"}, unique: unique))
    end

    test "compares only the args in :keys" do
      {:ok, %{id: id}} = enqueue(KeysWorker.new(%{attempt_id: 7, note: "first"}))

      assert {:ok, %{id: ^id, conflict?: true}} =
               enqueue(KeysWorker.new(%{attempt_id: 7, note: "second"}))

      assert {:ok, %{conflict?: false}} = enqueue(KeysWorker.new(%{attempt_id: 8, note: "first"}))
    end

    test "as an Ecto.Multi step, returns the holder of a held key" do
      multi =
        Ecto.Multi.new()
        |> PgQueue.insert(:first, SuccessfulWorker.new(%{n: 1}))
        |> PgQueue.insert(:second, fn _changes -> SuccessfulWorker.new(%{n: 1}) end)

      assert {:ok, %{first: %Job{id: id, conflict?: false}, second: second}} =
               with_testing_mode(:manual, fn -> TestRepo.transact(multi) end)

      assert %Job{id: ^id, conflict?: true} = second
    end

    test "runs in the caller's transaction" do
      {:ok, {first, second}} =
        TestRepo.transact(fn ->
          {:ok, first} = enqueue(SuccessfulWorker.new(%{n: 1}))
          {:ok, second} = enqueue(SuccessfulWorker.new(%{n: 1}))
          {:ok, {first, second}}
        end)

      assert %Job{conflict?: false, id: id} = first
      assert %Job{conflict?: true, id: ^id} = second
    end

    test "is rolled back with the caller's transaction, key and all" do
      assert {:error, :rolled_back} =
               TestRepo.transact(fn ->
                 {:ok, _job} = enqueue(SuccessfulWorker.new(%{n: 1}))
                 {:error, :rolled_back}
               end)

      assert Pgmq.list(@queue) == []
      assert {:ok, %{conflict?: false}} = enqueue(SuccessfulWorker.new(%{n: 1}))
    end

    test "runs every job under inline testing, where there is no queue to compare with" do
      Process.register(self(), :pg_queue_unique_test)

      with_testing_mode(:inline, fn ->
        {:ok, _job} = PgQueue.insert(InlineWorker.new(%{n: 1}))
        {:ok, _job} = PgQueue.insert(InlineWorker.new(%{n: 1}))
      end)

      assert_received {:performed, %{"n" => 1}}
      assert_received {:performed, %{"n" => 1}}
    end
  end

  describe "insert_all/2 of unique jobs" do
    defp enqueue_all(jobs), do: with_testing_mode(:manual, fn -> PgQueue.insert_all(jobs) end)

    test "checks each one, in order, between the batches of the others" do
      assert [
               %Job{id: plain, conflict?: false},
               %Job{id: first, conflict?: false},
               %Job{id: first, conflict?: true},
               %Job{id: other_plain, conflict?: false},
               %Job{id: second, conflict?: false}
             ] =
               enqueue_all([
                 PlainWorker.new(%{n: 1}),
                 IncompleteWorker.new(%{n: 1}),
                 IncompleteWorker.new(%{n: 1}),
                 PlainWorker.new(%{n: 1}),
                 IncompleteWorker.new(%{n: 2})
               ])

      # Each queue's jobs are numbered in the order given, the duplicate left out.
      assert queued_ids() == [plain, first, other_plain, second]

      assert [nil, %{"x-pgqueue-unique" => _}, nil, %{"x-pgqueue-unique" => _}] =
               Enum.map(Pgmq.list(@queue), & &1.headers)
    end

    test "names a job enqueued before the call, or finished within its period" do
      {:ok, %{id: completed}} = enqueue(SuccessfulWorker.new(%{n: 2}))
      assert %{completed: 1} = PgQueue.drain_queue(@queue)
      {:ok, %{id: queued}} = enqueue(IncompleteWorker.new(%{n: 1}))

      assert [
               %Job{id: ^queued, conflict?: true},
               %Job{conflict?: false},
               %Job{id: ^completed, conflict?: true}
             ] =
               enqueue_all([
                 IncompleteWorker.new(%{n: 1}),
                 PlainWorker.new(%{n: 3}),
                 SuccessfulWorker.new(%{n: 2})
               ])
    end

    test "rolls every batch back when a job is refused" do
      refused = %{SuccessfulWorker.new(%{n: 2}) | ack: :delete}

      assert_raise ArgumentError, ~r/need ack: :archive/, fn ->
        enqueue_all([PlainWorker.new(%{n: 1}), IncompleteWorker.new(%{n: 1}), refused])
      end

      assert Pgmq.list(@queue) == []
    end
  end

  describe "a cron entry with a unique worker" do
    test "claims a minute whose job's key is held, and enqueues nothing new" do
      crontab = [{"* * * * *", IncompleteWorker}]
      tick = ~U[2026-12-07 12:05:00Z]

      fire = fn tick ->
        with_testing_mode(:manual, fn -> PgQueue.Cron.fire(tick, crontab: crontab) end)
      end

      assert [%Job{id: id, conflict?: false}] = fire.(tick)
      assert [%Job{id: ^id, conflict?: true}] = fire.(DateTime.add(tick, 60))
      assert queued_ids() == [id]
    end

    test "raises as the scheduler starts for an ack its unique options refuse" do
      for ack <- [:delete, :ignore] do
        assert_raise ArgumentError, ~r/need ack: :archive/, fn ->
          PgQueue.Cron.start_link(crontab: [{"* * * * *", SuccessfulWorker, ack: ack}])
        end
      end
    end
  end

  describe "the queue's indexes" do
    test "create/1 adds them to a queue that lacks them, once" do
      TestRepo.query!("SELECT pgmq.create('uniques_bare')")
      assert unique_indexes("uniques_bare") == []

      :ok = Pgmq.create(:uniques_bare)
      :ok = Pgmq.create(:uniques_bare)

      assert unique_indexes("uniques_bare") == [
               "a_uniques_bare_unique_idx",
               "q_uniques_bare_unique_idx"
             ]
    end

    test "a queue without them refuses unique jobs, saying what to run" do
      TestRepo.query!("SELECT pgmq.create('uniques_bare')")
      job = IncompleteWorker.new(%{n: 1}, queue: :uniques_bare)

      # In a transaction of its own: the failed statement aborts it, not the test's.
      assert_raise ArgumentError, ~r/has no index for unique jobs.*PgQueue.Pgmq.create/s, fn ->
        TestRepo.transact(fn -> {:ok, enqueue(job)} end)
      end

      :ok = Pgmq.create(:uniques_bare)
      assert {:ok, %{conflict?: false}} = enqueue(job)
    end

    test "unique_indexes_sql/2 builds them concurrently when asked" do
      assert [queue_index, archive_index] = Pgmq.unique_indexes_sql(:uniques, concurrently: true)
      assert queue_index =~ "CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS q_uniques_unique_idx"
      assert archive_index =~ "CREATE INDEX CONCURRENTLY IF NOT EXISTS a_uniques_unique_idx"
    end

    test "requeueing an archived job breaks the queue's unique index while its key is queued" do
      {:ok, %{id: id}} = enqueue(SuccessfulWorker.new(%{outcome: "discard"}))
      assert %{discarded: 1} = PgQueue.drain_queue(@queue)
      {:ok, %{conflict?: false}} = enqueue(SuccessfulWorker.new(%{outcome: "discard"}))

      assert_raise Postgrex.Error, ~r/unique_violation|duplicate key/, fn ->
        TestRepo.transact(fn -> {:ok, Pgmq.requeue_archived(@queue, id, %{"worker" => "x"})} end)
      end
    end
  end

  defp unique_indexes(queue) do
    TestRepo.query!(
      "SELECT indexname FROM pg_indexes WHERE schemaname = 'pgmq' " <>
        "AND tablename IN ('q_' || $1, 'a_' || $1) AND indexname LIKE '%unique_idx' " <>
        "ORDER BY indexname",
      [queue]
    ).rows
    |> List.flatten()
  end
end

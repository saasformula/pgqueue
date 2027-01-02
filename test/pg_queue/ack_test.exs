defmodule PgQueue.AckTest.Outcome do
  @moduledoc false

  # The worker result a test asks for through the job's args.
  def of(%PgQueue.Job{args: %{"outcome" => outcome}}) do
    case outcome do
      "ok" -> :ok
      "cancel" -> {:cancel, :stop}
      "error" -> {:error, :boom}
      "snooze" -> {:snooze, 60}
    end
  end

  # Reports which messages are still queued when a hook runs, so a test can
  # check it ran before the acknowledgement removed this one.
  def report(hook, job) do
    queued = Enum.map(PgQueue.Pgmq.list(job.queue), & &1.msg_id)
    send(:pg_queue_ack_test, {hook, job.id, queued})
  end
end

defmodule PgQueue.AckTest.ArchiveWorker do
  @moduledoc false
  use PgQueue.Worker, queue: :acks, max_attempts: 1

  @impl true
  def perform(job), do: PgQueue.AckTest.Outcome.of(job)
end

defmodule PgQueue.AckTest.DeleteWorker do
  @moduledoc false
  use PgQueue.Worker, queue: :acks, max_attempts: 1, ack: :delete

  @impl true
  def perform(job), do: PgQueue.AckTest.Outcome.of(job)

  @impl true
  def on_cancel(job, _reason), do: PgQueue.AckTest.Outcome.report(:on_cancel, job)

  @impl true
  def on_discard(job, _reason), do: PgQueue.AckTest.Outcome.report(:on_discard, job)
end

defmodule PgQueue.AckTest.IgnoreWorker do
  @moduledoc false
  use PgQueue.Worker, queue: :acks, max_attempts: 1, ack: :ignore

  # Removes its own message when it succeeds, as a worker that settles it in
  # the transaction recording its work does, unless the test asks it not to.
  @impl true
  def perform(job) do
    outcome = PgQueue.AckTest.Outcome.of(job)

    if outcome == :ok and !job.args["keep"],
      do: true = PgQueue.Pgmq.delete(job.queue, job.id)

    outcome
  end

  @impl true
  def on_cancel(job, _reason), do: PgQueue.AckTest.Outcome.report(:on_cancel, job)

  @impl true
  def on_discard(job, _reason), do: PgQueue.AckTest.Outcome.report(:on_discard, job)
end

defmodule PgQueue.AckTest do
  @moduledoc """
  Covers `:ack`: a completed job's message is archived, deleted or left to its
  worker; a cancelled, discarded or undecodable one is always archived.
  """
  use PgQueue.QueueCase, async: false

  @moduletag :capture_log

  import PgQueue.Testing, only: [with_testing_mode: 2, all_enqueued: 1]

  alias PgQueue.AckTest.ArchiveWorker
  alias PgQueue.AckTest.DeleteWorker
  alias PgQueue.AckTest.IgnoreWorker
  alias PgQueue.Pgmq

  @queue :acks

  setup do
    Pgmq.create(@queue)
    Process.register(self(), :pg_queue_ack_test)
    :ok
  end

  defp enqueue(job), do: with_testing_mode(:manual, fn -> PgQueue.insert(job) end)

  describe "a job with the default ack" do
    test "is archived with its outcome" do
      for {outcome, status} <- [
            {"ok", "completed"},
            {"cancel", "cancelled"},
            {"error", "discarded"}
          ] do
        {:ok, %{id: msg_id}} = enqueue(ArchiveWorker.new(%{outcome: outcome}))

        PgQueue.drain_queue(@queue)

        assert %{msg_id: ^msg_id, status: ^status} =
                 Enum.find(Pgmq.archived(@queue), &(&1.msg_id == msg_id))
      end

      assert Pgmq.list(@queue) == []
    end
  end

  describe "a job with ack: :delete" do
    test "leaves nothing in the archive when it completes" do
      {:ok, _job} = enqueue(DeleteWorker.new(%{outcome: "ok"}))

      assert %{completed: 1} = PgQueue.drain_queue(@queue)
      assert Pgmq.archived(@queue) == []
      assert Pgmq.list(@queue) == []
    end

    test "is archived cancelled when it cancels itself, after on_cancel/2 ran" do
      {:ok, %{id: msg_id}} = enqueue(DeleteWorker.new(%{outcome: "cancel"}))

      assert %{cancelled: 1} = PgQueue.drain_queue(@queue)

      # The hook saw the message still on the queue: it ran first.
      assert_received {:on_cancel, ^msg_id, [^msg_id]}
      refute_received {:on_discard, _, _}
      assert [%{msg_id: ^msg_id, status: "cancelled"}] = Pgmq.archived(@queue)
      assert Pgmq.list(@queue) == []
    end

    test "is archived discarded once it exhausts its attempts, after on_discard/2 ran" do
      {:ok, %{id: msg_id}} = enqueue(DeleteWorker.new(%{outcome: "error"}))

      assert %{discarded: 1} = PgQueue.drain_queue(@queue)

      # The hook saw the message still on the queue: it ran first.
      assert_received {:on_discard, ^msg_id, [^msg_id]}
      assert [%{msg_id: ^msg_id, status: "discarded"}] = Pgmq.archived(@queue)
      assert Pgmq.list(@queue) == []
    end

    test "still retries with attempts left" do
      {:ok, %{id: msg_id}} = enqueue(DeleteWorker.new(%{outcome: "error"}, max_attempts: 2))

      assert %{retried: 1} = PgQueue.drain_queue(@queue)
      assert [%{msg_id: ^msg_id, read_ct: 1}] = Pgmq.list(@queue)

      Pgmq.make_all_visible(@queue)
      assert %{discarded: 1} = PgQueue.drain_queue(@queue)
      assert [%{msg_id: ^msg_id, status: "discarded"}] = Pgmq.archived(@queue)
      assert Pgmq.list(@queue) == []
    end

    test "still snoozes without consuming an attempt" do
      {:ok, %{id: msg_id}} = enqueue(DeleteWorker.new(%{outcome: "snooze"}))

      assert %{snoozed: 1} = PgQueue.drain_queue(@queue)
      assert [%{msg_id: ^msg_id, read_ct: 0}] = Pgmq.list(@queue)
      assert Pgmq.archived(@queue) == []
    end

    test "is archived discarded when its worker module is gone" do
      # The ack is read from the message, but a job that cannot run fails, and
      # a failure is archived whatever the ack.
      {:ok, msg_id} =
        Pgmq.send(@queue, %{
          "worker" => "Elixir.PgQueue.AckTest.NoSuchWorker",
          "args" => %{},
          "max_attempts" => 1,
          "ack" => "delete"
        })

      assert %{discarded: 1} = PgQueue.drain_queue(@queue)
      assert [%{msg_id: ^msg_id, status: "discarded"}] = Pgmq.archived(@queue)
      assert Pgmq.list(@queue) == []
    end
  end

  describe "a job with ack: :ignore" do
    test "is left to its worker when it completes" do
      {:ok, _job} = enqueue(IgnoreWorker.new(%{outcome: "ok"}))

      assert %{completed: 1} = PgQueue.drain_queue(@queue)
      assert Pgmq.archived(@queue) == []
      assert Pgmq.list(@queue) == []
    end

    test "is archived cancelled when it cancels itself, after on_cancel/2 ran" do
      {:ok, %{id: msg_id}} = enqueue(IgnoreWorker.new(%{outcome: "cancel"}))

      assert %{cancelled: 1} = PgQueue.drain_queue(@queue)

      # The hook saw the message still on the queue: it ran first.
      assert_received {:on_cancel, ^msg_id, [^msg_id]}
      refute_received {:on_discard, _, _}
      assert [%{msg_id: ^msg_id, status: "cancelled"}] = Pgmq.archived(@queue)
      assert Pgmq.list(@queue) == []
    end

    test "stays claimed when its worker didn't remove it" do
      {:ok, %{id: msg_id}} = enqueue(IgnoreWorker.new(%{outcome: "ok", keep: true}))

      assert %{completed: 1} = PgQueue.drain_queue(@queue)
      assert [%{msg_id: ^msg_id}] = Pgmq.list(@queue)
      assert Pgmq.archived(@queue) == []
    end

    test "is archived discarded once it exhausts its attempts, after on_discard/2 ran" do
      {:ok, %{id: msg_id}} = enqueue(IgnoreWorker.new(%{outcome: "error"}))

      assert %{discarded: 1} = PgQueue.drain_queue(@queue)
      assert_received {:on_discard, ^msg_id, [^msg_id]}
      assert [%{msg_id: ^msg_id, status: "discarded"}] = Pgmq.archived(@queue)
      assert Pgmq.list(@queue) == []
    end

    test "still retries with attempts left" do
      {:ok, %{id: msg_id}} =
        enqueue(IgnoreWorker.new(%{outcome: "error"}, max_attempts: 2))

      assert %{retried: 1} = PgQueue.drain_queue(@queue)
      assert [%{msg_id: ^msg_id, read_ct: 1}] = Pgmq.list(@queue)
    end
  end

  describe "Pgmq.delete/3" do
    test "says whether it removed the message" do
      {:ok, [first, second]} = Pgmq.send_batch(@queue, [%{"n" => 1}, %{"n" => 2}])

      assert Pgmq.delete(@queue, first) == true
      # Already gone: another execution acknowledged it first.
      assert Pgmq.delete(@queue, first) == false
      assert Enum.map(Pgmq.list(@queue), & &1.msg_id) == [second]
    end

    test "given :enqueued_at, removes only the message enqueued then" do
      {:ok, msg_id} = Pgmq.send(@queue, %{"n" => 1})
      [%{enqueued_at: enqueued_at}] = Pgmq.list(@queue)

      # The same msg_id, as a queue created again numbers it, enqueued at
      # another time: nothing is removed.
      assert Pgmq.delete(@queue, msg_id, enqueued_at: DateTime.add(enqueued_at, -1)) == false
      assert [%{msg_id: ^msg_id}] = Pgmq.list(@queue)

      assert Pgmq.delete(@queue, msg_id, enqueued_at: enqueued_at) == true
      assert Pgmq.delete(@queue, msg_id, enqueued_at: enqueued_at) == false
      assert Pgmq.list(@queue) == []
    end
  end

  describe "Pgmq.archive/5" do
    test "never archives a message without its outcome" do
      {:ok, msg_id} = Pgmq.send(@queue, %{"n" => 1})

      # A job's process can be killed after any statement. An archive that
      # drops updates stands in for a kill right after the message moved:
      # an outcome written by a later statement is lost.
      TestRepo.query!("CREATE RULE lost AS ON UPDATE TO pgmq.a_acks DO INSTEAD NOTHING")

      assert Pgmq.archive(@queue, msg_id, "discarded", %{reason: "boom"}) == true

      assert [
               %{
                 msg_id: ^msg_id,
                 status: "discarded",
                 metadata: %{"reason" => "boom"},
                 message: message
               }
             ] =
               Pgmq.archived(@queue)

      assert message == %{"n" => 1}
      assert Pgmq.list(@queue) == []
    end

    test "says whether it moved the message, and the first outcome stands" do
      {:ok, msg_id} = Pgmq.send(@queue, %{"n" => 1})

      assert Pgmq.archive(@queue, msg_id, "completed", %{by: "first"}) == true
      assert Pgmq.archive(@queue, msg_id, "discarded", %{by: "second"}) == false

      assert [%{status: "completed", metadata: %{"by" => "first"}}] = Pgmq.archived(@queue)
      assert Pgmq.archive(@queue, msg_id + 1, "completed") == false
    end

    test "keeps an outcome the queued message already carries" do
      {:ok, msg_id} = Pgmq.send(@queue, %{"n" => 1, "__pgqueue_status" => "cancelled"})

      assert Pgmq.archive(@queue, msg_id, "completed") == true
      assert [%{msg_id: ^msg_id, status: "cancelled"}] = Pgmq.archived(@queue)
    end

    test "gives a message archived elsewhere without an outcome this one" do
      {:ok, msg_id} = Pgmq.send(@queue, %{"n" => 1})
      TestRepo.query!("SELECT pgmq.archive('acks', $1::bigint)", [msg_id])
      assert [%{status: nil}] = Pgmq.archived(@queue)

      assert Pgmq.archive(@queue, msg_id, "cancelled", %{reason: "late"}) == false

      assert [%{msg_id: ^msg_id, status: "cancelled", metadata: %{"reason" => "late"}}] =
               Pgmq.archived(@queue)
    end

    test "given :enqueued_at, touches only the message enqueued then" do
      {:ok, msg_id} = Pgmq.send(@queue, %{"n" => 1})
      [%{enqueued_at: enqueued_at}] = Pgmq.list(@queue)
      other = DateTime.add(enqueued_at, -1)

      assert Pgmq.archive(@queue, msg_id, "completed", %{}, enqueued_at: other) == false
      assert [%{msg_id: ^msg_id, message: message}] = Pgmq.list(@queue)
      assert message == %{"n" => 1}
      assert Pgmq.archived(@queue) == []

      # Nor does it stamp one archived elsewhere.
      TestRepo.query!("SELECT pgmq.archive('acks', $1::bigint)", [msg_id])
      assert Pgmq.archive(@queue, msg_id, "completed", %{}, enqueued_at: other) == false
      assert [%{status: nil}] = Pgmq.archived(@queue)

      {:ok, next} = Pgmq.send(@queue, %{"n" => 2})
      [%{enqueued_at: enqueued_at}] = Pgmq.list(@queue)
      assert Pgmq.archive(@queue, next, "completed", %{}, enqueued_at: enqueued_at) == true
      assert %{status: "completed"} = Enum.find(Pgmq.archived(@queue), &(&1.msg_id == next))
    end

    test "raises on a missing queue" do
      for opts <- [[], [enqueued_at: DateTime.utc_now()]] do
        assert_raise Postgrex.Error, ~r/undefined_table/, fn ->
          Pgmq.archive(:acks_missing, 1, "completed", %{}, opts)
        end
      end
    end
  end

  describe "the per-job :ack option" do
    test "makes a job on an archiving worker delete" do
      {:ok, _job} = enqueue(ArchiveWorker.new(%{outcome: "ok"}, ack: :delete))

      assert %{completed: 1} = PgQueue.drain_queue(@queue)
      assert Pgmq.archived(@queue) == []
    end

    test "makes a job on a deleting worker archive" do
      {:ok, %{id: msg_id}} = enqueue(DeleteWorker.new(%{outcome: "ok"}, ack: :archive))

      assert %{completed: 1} = PgQueue.drain_queue(@queue)
      assert [%{msg_id: ^msg_id, status: "completed"}] = Pgmq.archived(@queue)
    end

    test "accepts only :archive, :delete or :ignore" do
      assert_raise ArgumentError, ~r/:ack must be :archive, :delete or :ignore/, fn ->
        ArchiveWorker.new(%{}, ack: :drop)
      end
    end
  end

  describe "the message payload" do
    test "carries ack only when it is not the default" do
      refute Map.has_key?(PgQueue.encode(ArchiveWorker.new(%{})), "ack")
      assert %{"ack" => "delete"} = PgQueue.encode(DeleteWorker.new(%{}))
      assert %{"ack" => "ignore"} = PgQueue.encode(IgnoreWorker.new(%{}))
    end

    test "carries the job's metadata as \"meta\"" do
      job = ArchiveWorker.new(%{}, metadata: %{source: "test"})
      assert %{"meta" => %{source: "test"}} = PgQueue.encode(job)

      {:ok, _job} = enqueue(job)
      assert [%{metadata: %{"source" => "test"}}] = all_enqueued(@queue)
    end

    test "new/2 refuses metadata under its former name" do
      assert_raise ArgumentError, ~r/the :meta option is now :metadata/, fn ->
        ArchiveWorker.new(%{}, meta: %{source: "test"})
      end
    end

    test "decodes back to the job's ack, defaulting to :archive" do
      {:ok, _job} = enqueue(DeleteWorker.new(%{}))
      {:ok, _job} = enqueue(ArchiveWorker.new(%{}))
      {:ok, _id} = Pgmq.send(@queue, %{"worker" => to_string(ArchiveWorker), "args" => %{}})

      assert [%{ack: :delete}, %{ack: :archive}, %{ack: :archive}] = all_enqueued(@queue)
    end
  end

  describe "an undecodable message" do
    test "is archived discarded even when it asks to be deleted" do
      {:ok, msg_id} = Pgmq.send(@queue, %{"ack" => "delete", "not" => "a job"})

      assert %{discarded: 1} = PgQueue.drain_queue(@queue)
      assert [%{msg_id: ^msg_id, status: "discarded"}] = Pgmq.archived(@queue)
    end
  end

  describe "a job whose ack mode is not recognized" do
    # It decodes with ack: :invalid and fails through the normal retry/discard
    # path — same contract as an unknown worker — instead of running under
    # acknowledgement semantics this node cannot honor, or being discarded as
    # undecodable at claim time.
    test "fails and retries without running the worker, then discards" do
      {:ok, msg_id} =
        Pgmq.send(@queue, %{
          "worker" => to_string(ArchiveWorker),
          "args" => %{"outcome" => "ok"},
          "max_attempts" => 2,
          "ack" => "pg_queue_ack_test_no_such_ack"
        })

      # Ran, the "ok" outcome would complete the job; it is retried instead.
      assert %{retried: 1} = PgQueue.drain_queue(@queue)

      # The retry backoff has not elapsed; wake the message for its last attempt.
      Pgmq.make_all_visible(@queue)
      assert %{discarded: 1} = PgQueue.drain_queue(@queue)

      assert [%{msg_id: ^msg_id, status: "discarded", metadata: %{"reason" => reason}}] =
               Pgmq.archived(@queue)

      assert reason =~ "unknown_ack"
    end

    test "includes one whose ack is not even a string" do
      {:ok, msg_id} =
        Pgmq.send(@queue, %{
          "worker" => to_string(ArchiveWorker),
          "args" => %{"outcome" => "ok"},
          "max_attempts" => 1,
          "ack" => 42
        })

      assert %{discarded: 1} = PgQueue.drain_queue(@queue)

      assert [%{msg_id: ^msg_id, status: "discarded", metadata: %{"reason" => reason}}] =
               Pgmq.archived(@queue)

      assert reason =~ "unknown_ack"
    end
  end

  describe "compile-time options" do
    test "a worker rejects an unknown ack" do
      assert_raise ArgumentError, ~r/:ack must be :archive, :delete or :ignore/, fn ->
        Code.compile_quoted(
          quote do
            defmodule PgQueue.AckTest.BadAckWorker do
              use PgQueue.Worker, ack: :drop
            end
          end
        )
      end
    end

    test "a chain can hold on predecessors whatever its ack" do
      # Cancelled and discarded jobs are archived whatever the ack, so a hold
      # policy always finds them.
      for {ack, name} <- [
            delete: PgQueue.AckTest.HoldingDeleteChain,
            ignore: PgQueue.AckTest.HoldingIgnoreChain
          ] do
        Code.compile_quoted(
          quote do
            defmodule unquote(name) do
              use PgQueue.Chain,
                ack: unquote(ack),
                chain: [by: :worker, on_cancelled: :hold, on_discarded: :hold]

              @impl PgQueue.Chain
              def process(_job), do: :ok
            end
          end
        )
      end
    end
  end
end

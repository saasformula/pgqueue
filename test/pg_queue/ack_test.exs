defmodule PgQueue.AckTest.Outcome do
  @moduledoc false

  # The worker result a test asks for through the job's args.
  def of(%PgQueue.Job{args: %{"outcome" => outcome}}) do
    case outcome do
      "ok" -> :ok
      "cancel" -> {:cancel, :stop}
      "discard" -> {:discard, :drop}
      "error" -> {:error, :boom}
      "snooze" -> {:snooze, 60}
    end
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

  # Reports which messages are still queued when the hook runs, so a test can
  # check it ran before the acknowledgement removed this one.
  @impl true
  def on_discard(job, _reason) do
    queued = Enum.map(PgQueue.Pgmq.list(job.queue), & &1.msg_id)
    send(:pg_queue_ack_test, {:on_discard, job.id, queued})
  end
end

defmodule PgQueue.AckTest.IgnoreWorker do
  @moduledoc false
  use PgQueue.Worker, queue: :acks, max_attempts: 1, ack: :ignore

  # Removes its own message first, as a worker that settles it in its own
  # transaction does, unless the test asks it not to.
  @impl true
  def perform(job) do
    unless job.args["keep"], do: true = PgQueue.Pgmq.delete(job.queue, job.id)
    PgQueue.AckTest.Outcome.of(job)
  end

  @impl true
  def on_discard(job, _reason), do: send(:pg_queue_ack_test, {:on_discard, job.id})
end

defmodule PgQueue.AckTest do
  @moduledoc """
  Covers the per-job acknowledgement setting: a finished job's message is
  archived by default, or deleted when the job carries `ack: :delete` — set
  on the worker or per job, carried in the message, and read from the claimed
  job. Retries, snoozes and the `on_discard/2` ordering are unchanged, and a
  message that cannot be decoded is archived whatever it asks for.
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
            {"discard", "discarded"}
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
    test "leaves nothing in the archive when it completes, is cancelled or discards itself" do
      for {outcome, tally} <- [
            {"ok", :completed},
            {"cancel", :cancelled},
            {"discard", :discarded}
          ] do
        {:ok, _job} = enqueue(DeleteWorker.new(%{outcome: outcome}))

        assert %{^tally => 1} = PgQueue.drain_queue(@queue)
      end

      assert Pgmq.archived(@queue) == []
      assert Pgmq.list(@queue) == []
    end

    test "is deleted once it exhausts its attempts, after on_discard/2 ran" do
      {:ok, %{id: msg_id}} = enqueue(DeleteWorker.new(%{outcome: "error"}))

      assert %{discarded: 1} = PgQueue.drain_queue(@queue)

      # The hook saw the message still on the queue: it ran first.
      assert_received {:on_discard, ^msg_id, [^msg_id]}
      assert Pgmq.archived(@queue) == []
      assert Pgmq.list(@queue) == []
    end

    test "still retries with attempts left" do
      {:ok, %{id: msg_id}} = enqueue(DeleteWorker.new(%{outcome: "error"}, max_attempts: 2))

      assert %{retried: 1} = PgQueue.drain_queue(@queue)
      assert [%{msg_id: ^msg_id, read_ct: 1}] = Pgmq.list(@queue)

      Pgmq.make_all_visible(@queue)
      assert %{discarded: 1} = PgQueue.drain_queue(@queue)
      assert Pgmq.archived(@queue) == []
      assert Pgmq.list(@queue) == []
    end

    test "still snoozes without consuming an attempt" do
      {:ok, %{id: msg_id}} = enqueue(DeleteWorker.new(%{outcome: "snooze"}))

      assert %{snoozed: 1} = PgQueue.drain_queue(@queue)
      assert [%{msg_id: ^msg_id, read_ct: 0}] = Pgmq.list(@queue)
      assert Pgmq.archived(@queue) == []
    end

    test "is deleted without its worker module loaded" do
      {:ok, _id} =
        Pgmq.send(@queue, %{
          "worker" => "Elixir.PgQueue.AckTest.NoSuchWorker",
          "args" => %{},
          "max_attempts" => 1,
          "ack" => "delete"
        })

      assert %{discarded: 1} = PgQueue.drain_queue(@queue)
      assert Pgmq.archived(@queue) == []
      assert Pgmq.list(@queue) == []
    end
  end

  describe "a job with ack: :ignore" do
    test "is left to its worker when it completes, is cancelled or discards itself" do
      for {outcome, tally} <- [
            {"ok", :completed},
            {"cancel", :cancelled},
            {"discard", :discarded}
          ] do
        {:ok, _job} = enqueue(IgnoreWorker.new(%{outcome: outcome}))

        assert %{^tally => 1} = PgQueue.drain_queue(@queue)
      end

      assert Pgmq.archived(@queue) == []
      assert Pgmq.list(@queue) == []
    end

    test "stays claimed when its worker didn't remove it" do
      {:ok, %{id: msg_id}} = enqueue(IgnoreWorker.new(%{outcome: "ok", keep: true}))

      assert %{completed: 1} = PgQueue.drain_queue(@queue)
      assert [%{msg_id: ^msg_id}] = Pgmq.list(@queue)
      assert Pgmq.archived(@queue) == []
    end

    test "is deleted once it exhausts its attempts, after on_discard/2 ran" do
      {:ok, %{id: msg_id}} = enqueue(IgnoreWorker.new(%{outcome: "error", keep: true}))

      assert %{discarded: 1} = PgQueue.drain_queue(@queue)
      assert_received {:on_discard, ^msg_id}
      assert Pgmq.archived(@queue) == []
      assert Pgmq.list(@queue) == []
    end

    test "still retries with attempts left" do
      {:ok, %{id: msg_id}} =
        enqueue(IgnoreWorker.new(%{outcome: "error", keep: true}, max_attempts: 2))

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
    test "carries ack only when it is :delete" do
      refute Map.has_key?(PgQueue.encode(ArchiveWorker.new(%{})), "ack")
      assert %{"ack" => "delete"} = PgQueue.encode(DeleteWorker.new(%{}))
      assert %{"ack" => "ignore"} = PgQueue.encode(IgnoreWorker.new(%{}))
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

    test "a chain cannot hold on predecessors it deletes" do
      assert_raise ArgumentError, ~r/cannot be combined with ack: :delete/, fn ->
        Code.compile_quoted(
          quote do
            defmodule PgQueue.AckTest.HoldingDeleteChain do
              use PgQueue.Chain, ack: :delete, chain: [by: :worker, on_discarded: :hold]
            end
          end
        )
      end
    end
  end
end

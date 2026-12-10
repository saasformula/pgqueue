defmodule PgQueue.InsertAllTest.Echo do
  @moduledoc false
  use PgQueue.Worker, queue: :bulk, max_attempts: 1

  # Tells the test it ran, then returns the result the args ask for.
  @impl true
  def perform(%PgQueue.Job{args: args}) do
    send(:pg_queue_insert_all_test, {:ran, args["n"]})

    case args["outcome"] do
      "error" -> {:error, :boom}
      _ok -> :ok
    end
  end
end

defmodule PgQueue.InsertAllTest.Chained do
  @moduledoc false
  use PgQueue.Chain, queue: :bulk_chain, chain: [by: [args: :account]]

  @impl PgQueue.Chain
  def process(_job), do: :ok
end

defmodule PgQueue.InsertAllTest do
  @moduledoc """
  Covers `PgQueue.insert_all/2`: consecutive jobs that share a queue and a
  delay go out as one `pgmq.send_batch`, every batch in one transaction,
  `msg_id`s in the order given, chain partitions stamped per message, and the
  inline testing mode running each job in turn.
  """
  use PgQueue.QueueCase, async: false

  @moduletag :capture_log

  import PgQueue.Testing, only: [with_testing_mode: 2, all_enqueued: 1]

  alias PgQueue.InsertAllTest.Chained
  alias PgQueue.InsertAllTest.Echo
  alias PgQueue.Pgmq

  setup do
    Enum.each([:bulk, :bulk_other, :bulk_chain], &Pgmq.create/1)
    Process.register(self(), :pg_queue_insert_all_test)
    :ok
  end

  defp insert_all(jobs, opts \\ []),
    do: with_testing_mode(:manual, fn -> PgQueue.insert_all(jobs, opts) end)

  defp msg_ids(queue), do: Enum.map(Pgmq.list(queue), & &1.msg_id)

  describe "enqueuing" do
    test "returns the jobs in the order given, each with the msg_id it was stored under" do
      jobs = insert_all(Enum.map(1..3, &Echo.new(%{n: &1})))

      assert [%{args: %{"n" => 1}}, %{args: %{"n" => 2}}, %{args: %{"n" => 3}}] = jobs
      assert Enum.map(jobs, & &1.id) == msg_ids(:bulk)

      assert Enum.map(all_enqueued(:bulk), &{&1.id, &1.worker, &1.args}) ==
               Enum.map(jobs, &{&1.id, Echo, &1.args})
    end

    test "enqueues nothing for no jobs" do
      assert insert_all([]) == []
      assert with_testing_mode(:inline, fn -> PgQueue.insert_all([]) end) == []
    end

    test "jobs it enqueued run like inserted ones" do
      [%{id: first}, %{id: second}] = insert_all([Echo.new(%{n: 1}), Echo.new(%{n: 2})])

      PgQueue.drain_queue(:bulk)

      assert_received {:ran, 1}
      assert_received {:ran, 2}

      assert [%{msg_id: ^second, status: "completed"}, %{msg_id: ^first, status: "completed"}] =
               Pgmq.archived(:bulk)
    end

    test "mixes queues and delays, numbering each queue's jobs in the order given" do
      [a, b, c, d] =
        insert_all([
          Echo.new(%{n: 1}),
          Echo.new(%{n: 2}, schedule_in: 3600),
          Echo.new(%{n: 3}),
          Echo.new(%{n: 4}, queue: :bulk_other)
        ])

      assert msg_ids(:bulk) == [a.id, b.id, c.id]
      assert msg_ids(:bulk_other) == [d.id]

      # Only the delayed job is invisible.
      assert Enum.map(Pgmq.read(:bulk, 30, 10), & &1.msg_id) == [a.id, c.id]
      %{vt: vt} = Enum.find(Pgmq.list(:bulk), &(&1.msg_id == b.id))
      assert DateTime.diff(vt, DateTime.utc_now()) > 3500
    end

    test ":schedule_in delays every job, over each job's own" do
      insert_all([Echo.new(%{n: 1}), Echo.new(%{n: 2}, schedule_in: 5)], schedule_in: 3600)

      assert length(Pgmq.list(:bulk)) == 2
      assert Pgmq.read(:bulk, 30, 10) == []
    end

    test "stamps each chained job with its partition's group, as insert/2 does" do
      [_one, _plain, _two] =
        insert_all([
          Chained.new(%{account: 1}),
          Echo.new(%{n: 1}, queue: :bulk_chain),
          Chained.new(%{account: 2})
        ])

      {:ok, %{id: single}} =
        with_testing_mode(:manual, fn -> PgQueue.insert(Chained.new(%{account: 1})) end)

      [one, plain, two, inserted] = Pgmq.list(:bulk_chain)

      assert %{"x-pgmq-group" => group_one} = one.headers
      assert %{"x-pgmq-group" => group_two} = two.headers
      assert group_one != group_two
      assert plain.headers == nil
      assert %{msg_id: ^single, headers: %{"x-pgmq-group" => ^group_one}} = inserted
    end

    test "enqueues every job or none" do
      assert_raise Postgrex.Error, fn ->
        insert_all([Echo.new(%{n: 1}), Echo.new(%{n: 2}, queue: :bulk_missing)])
      end

      assert Pgmq.list(:bulk) == []
    end
  end

  describe "under :inline testing" do
    test "runs every job now, in order, and enqueues nothing" do
      jobs =
        with_testing_mode(:inline, fn ->
          PgQueue.insert_all([Echo.new(%{n: 1}), Echo.new(%{n: 2})])
        end)

      assert [%{attempt: 1, args: %{"n" => 1}}, %{attempt: 1, args: %{"n" => 2}}] = jobs
      assert_received {:ran, 1}
      assert_received {:ran, 2}
      assert Pgmq.list(:bulk) == []
    end

    test "raises on the first job that fails, before running the rest" do
      assert_raise RuntimeError, ~r/failed: :boom/, fn ->
        with_testing_mode(:inline, fn ->
          PgQueue.insert_all([
            Echo.new(%{n: 1}),
            Echo.new(%{n: 2, outcome: "error"}),
            Echo.new(%{n: 3})
          ])
        end)
      end

      assert_received {:ran, 1}
      assert_received {:ran, 2}
      refute_received {:ran, 3}
    end
  end

  describe "Pgmq.send_batch/3 groups" do
    test "must name one group per payload" do
      assert_raise ArgumentError, ~r/one group per payload/, fn ->
        Pgmq.send_batch(:bulk, [%{"n" => 1}, %{"n" => 2}], groups: ["a"])
      end
    end
  end
end

defmodule PgQueue.CompositionTest.ChainByArgWorker do
  @moduledoc false
  use PgQueue.Chain, queue: :composition_chain, chain: [by: [args: :account_id]]

  @impl PgQueue.Chain
  def process(job), do: PgQueue.CompositionTest.ChainRunner.run(job)
end

defmodule PgQueue.CompositionTest.ChainByWorkerWorker do
  @moduledoc false
  use PgQueue.Chain, queue: :composition_chain

  @impl PgQueue.Chain
  def process(job), do: PgQueue.CompositionTest.ChainRunner.run(job)
end

defmodule PgQueue.CompositionTest.ChainByMetadataWorker do
  @moduledoc false
  use PgQueue.Chain, queue: :composition_chain, chain: [by: [metadata: :source_id]]

  @impl PgQueue.Chain
  def process(job), do: PgQueue.CompositionTest.ChainRunner.run(job)
end

defmodule PgQueue.CompositionTest.ChainHoldWorker do
  @moduledoc false
  use PgQueue.Chain,
    queue: :composition_chain,
    chain: [by: [args: :account_id], on_cancelled: :hold]

  @impl PgQueue.Chain
  def process(job), do: PgQueue.CompositionTest.ChainRunner.run(job)
end

defmodule PgQueue.ChainTest do
  @moduledoc """
  Covers `PgQueue.Chain` — the pgmq-backed port of Oban Pro-style chained
  execution — against the real pgmq install: strict ordering per partition, the
  `on_cancelled` policies, and the snooze-until-due behaviour.
  """
  use PgQueue.QueueCase, async: false

  import PgQueue.Testing, only: [with_testing_mode: 2]

  alias PgQueue.CompositionTest.{
    ChainByArgWorker,
    ChainByMetadataWorker,
    ChainByWorkerWorker,
    ChainHoldWorker,
    Log
  }

  alias PgQueue.Pgmq

  @queue :composition_chain

  setup do
    # Queues are provisioned by `PgQueue.Initializer` at boot in a host app;
    # this suite has no supervision tree, so create its queue in-transaction.
    Pgmq.create(@queue)
    Log.setup()
    {:ok, run_id: System.unique_integer([:positive])}
  end

  test "runs jobs that share a partition key strictly in order", %{run_id: run_id} do
    manual(fn ->
      {:ok, a1} = PgQueue.insert(ChainByArgWorker.new(args(run_id, "a1", account: 1)))
      {:ok, a2} = PgQueue.insert(ChainByArgWorker.new(args(run_id, "a2", account: 1)))
      {:ok, b1} = PgQueue.insert(ChainByArgWorker.new(args(run_id, "b1", account: 2)))

      drain()

      events = Log.events(run_id)

      # Same account -> strict order; different accounts -> independent.
      assert index(events, "a1") < index(events, "a2")
      assert Enum.sort(events) == ["a1", "a2", "b1"]

      assert state(a1) == "completed"
      assert state(a2) == "completed"
      assert state(b1) == "completed"
    end)
  end

  test "chains every job of a worker when partitioned by worker", %{run_id: run_id} do
    manual(fn ->
      {:ok, k1} = PgQueue.insert(ChainByWorkerWorker.new(args(run_id, "k1")))
      {:ok, k2} = PgQueue.insert(ChainByWorkerWorker.new(args(run_id, "k2")))

      drain()

      assert Log.events(run_id) == ["k1", "k2"]
      assert state(k1) == "completed"
      assert state(k2) == "completed"
    end)
  end

  test "does not chain jobs of different workers", %{run_id: run_id} do
    manual(fn ->
      # A pending predecessor from another worker on the same queue must not
      # block this worker's chain.
      {:ok, held} =
        PgQueue.insert(ChainByArgWorker.new(args(run_id, "held", account: 5)), schedule_in: 3600)

      {:ok, k1} = PgQueue.insert(ChainByWorkerWorker.new(args(run_id, "k1")))

      # A plain drain leaves the scheduled job invisible; k1 must not wait on it.
      PgQueue.drain_queue(@queue)

      assert Log.events(run_id) == ["k1"]
      assert state(k1) == "completed"
      assert state(held) == "pending"
    end)
  end

  test "ignores a cancelled predecessor by default", %{run_id: run_id} do
    manual(fn ->
      {:ok, p} =
        PgQueue.insert(ChainByArgWorker.new(args(run_id, "p", account: 7, outcome: "cancel")))

      {:ok, s} = PgQueue.insert(ChainByArgWorker.new(args(run_id, "s", account: 7)))

      drain()

      assert state(p) == "cancelled"
      assert state(s) == "completed"
      assert Log.events(run_id) == ["p", "s"]
    end)
  end

  test "holds the chain behind a cancelled predecessor when on_cancelled: :hold", %{
    run_id: run_id
  } do
    manual(fn ->
      {:ok, p} =
        PgQueue.insert(ChainHoldWorker.new(args(run_id, "p", account: 9, outcome: "cancel")))

      {:ok, s} = PgQueue.insert(ChainHoldWorker.new(args(run_id, "s", account: 9)))

      # Bounded passes: a held job snoozes forever, so the drain must not run
      # until the queue empties.
      drain(max_passes: 2)

      assert state(p) == "cancelled"
      assert state(s) == "pending"
      assert Log.events(run_id) == ["p"]
    end)
  end

  test "holds the chain behind a cancelled predecessor whatever the ack", %{run_id: run_id} do
    # A cancelled job is archived whatever its ack, so a hold finds it under
    # ack: :delete and ack: :ignore too.
    for {ack, account} <- [delete: 21, ignore: 22] do
      manual(fn ->
        {:ok, p} =
          PgQueue.insert(
            ChainHoldWorker.new(args(run_id, "p#{account}", account: account, outcome: "cancel"),
              ack: ack
            )
          )

        {:ok, s} =
          PgQueue.insert(
            ChainHoldWorker.new(args(run_id, "s#{account}", account: account), ack: ack)
          )

        drain(max_passes: 2)

        assert state(p) == "cancelled"
        assert state(s) == "pending"
      end)
    end
  end

  test "a retrying predecessor still blocks its successor (no retry reordering)", %{
    run_id: run_id
  } do
    # The reordering hazard pgmq documents for plain FIFO usage: a predecessor
    # waiting out a retry backoff must not let the successor overtake it.
    manual(fn ->
      {:ok, p} =
        PgQueue.insert(
          ChainByArgWorker.new(args(run_id, "p", account: 11, outcome: "fail_first"),
            max_attempts: 2
          )
        )

      {:ok, s} = PgQueue.insert(ChainByArgWorker.new(args(run_id, "s", account: 11)))

      # Pass 1: p fails into a backoff; s is claimed but must gate on p.
      # Later passes wake p's retry; only then may s run.
      drain()

      assert Log.events(run_id) == ["p", "p", "s"]
      assert state(p) == "completed"
      assert state(s) == "completed"
    end)
  end

  test "chained jobs are stamped with a per-partition FIFO group", %{run_id: run_id} do
    manual(fn ->
      {:ok, a1} = PgQueue.insert(ChainByArgWorker.new(args(run_id, "a1", account: 1)))
      {:ok, a2} = PgQueue.insert(ChainByArgWorker.new(args(run_id, "a2", account: 1)))
      {:ok, b1} = PgQueue.insert(ChainByArgWorker.new(args(run_id, "b1", account: 2)))
      {:ok, w1} = PgQueue.insert(ChainByWorkerWorker.new(args(run_id, "w1")))

      groups =
        Map.new(Pgmq.list(@queue), fn message ->
          {message.msg_id, message.headers["x-pgmq-group"]}
        end)

      # Same partition -> same group; different partition or worker -> different.
      assert groups[a1.id] == groups[a2.id]
      assert groups[a1.id] != groups[b1.id]
      assert groups[a1.id] != groups[w1.id]

      # The group is stored on the message, so its format must not drift.
      assert groups[a1.id] == "#{ChainByArgWorker}|args.account_id=1"
      assert groups[w1.id] == "#{ChainByWorkerWorker}"
    end)
  end

  test "grouped-head claiming takes one message per chain partition", %{run_id: run_id} do
    # What a `fifo: true` producer does: claim each partition's head only —
    # a2 is not even claimable while a1 is pending.
    manual(fn ->
      {:ok, a1} = PgQueue.insert(ChainByArgWorker.new(args(run_id, "a1", account: 1)))
      {:ok, _a2} = PgQueue.insert(ChainByArgWorker.new(args(run_id, "a2", account: 1)))
      {:ok, b1} = PgQueue.insert(ChainByArgWorker.new(args(run_id, "b1", account: 2)))

      claimed = Pgmq.read_grouped_head(@queue, 30, 10)

      assert Enum.map(claimed, & &1.msg_id) == [a1.id, b1.id]
    end)
  end

  test "snoozes until a future-scheduled predecessor is due, not on a fixed interval", %{
    run_id: run_id
  } do
    manual(fn ->
      {:ok, p} =
        PgQueue.insert(ChainByArgWorker.new(args(run_id, "p", account: 3), schedule_in: 3600))

      {:ok, s} = PgQueue.insert(ChainByArgWorker.new(args(run_id, "s", account: 3)))

      # A plain drain does not wake the scheduled predecessor: it stays +1h;
      # the successor runs its gate once and snoozes.
      PgQueue.drain_queue(@queue)

      s_message = queued_message(s.id)
      p_message = queued_message(p.id)

      # Snoozed until ~the predecessor's visibility time, not the 5s default —
      # and the snooze consumed no attempt (read_ct rolled back).
      assert_in_delta DateTime.diff(s_message.vt, p_message.vt), 0, 5
      assert s_message.read_ct == 0
      assert Log.events(run_id) == []
    end)
  end

  test "by: [metadata: key] partitions on the stored \"meta\"", %{run_id: run_id} do
    manual(fn ->
      # Scheduled, so only the chain can hold its successor back.
      {:ok, a1} = insert_from("a", args(run_id, "a1"), schedule_in: 3600)
      {:ok, a2} = insert_from("a", args(run_id, "a2"))
      {:ok, _b1} = insert_from("b", args(run_id, "b1"))

      # The group name is stored with each message, as "meta" is.
      group = ~s(#{ChainByMetadataWorker}|meta.source_id="a")
      assert %{"x-pgmq-group" => ^group} = queued_message(a1.id).headers

      PgQueue.drain_queue(@queue)
      assert Log.events(run_id) == ["b1"]
      assert state(a2) == "pending"
    end)
  end

  test "options are checked when the worker compiles" do
    for {opts, message} <- [
          {[chain: [by: [meta: :id]]],
           ~r/:by must be :worker or a list of args:\/metadata: keys/},
          {[chain: [by: [payload: :id]]],
           ~r/:by must be :worker or a list of args:\/metadata: keys/},
          {[chain: [by: :account]], ~r/:by must be :worker or a list of args:\/metadata: keys/},
          {[chain: [on_cancelled: :halt]], ~r/:on_cancelled must be :ignore or :hold/},
          {[chain: [on_canceled: :hold]], ~r/unknown keys \[:on_canceled\]/},
          {[wait: 1.5], ~r/:wait must be a non-negative integer/}
        ] do
      assert_raise ArgumentError, message, fn -> compile_chain(opts) end
    end
  end

  # --- helpers ------------------------------------------------------------

  defp compile_chain(opts) do
    name = Module.concat(__MODULE__, "Invalid#{System.unique_integer([:positive])}")

    Code.compile_quoted(
      quote do
        defmodule unquote(name) do
          use PgQueue.Chain, unquote(opts)
        end
      end
    )
  end

  defp insert_from(source_id, args, opts \\ []) do
    opts = Keyword.put(opts, :metadata, %{source_id: source_id})
    PgQueue.insert(ChainByMetadataWorker.new(args, opts))
  end

  defp args(run_id, label, opts \\ []) do
    %{"run_id" => run_id, "label" => label}
    |> put_opt("account_id", opts[:account])
    |> put_opt("outcome", opts[:outcome])
  end

  defp put_opt(map, _key, nil), do: map
  defp put_opt(map, key, value), do: Map.put(map, key, value)

  defp manual(fun), do: with_testing_mode(:manual, fun)

  defp drain(opts \\ []) do
    PgQueue.drain_queue(@queue, Keyword.merge([with_scheduled: true], opts))
  end

  defp index(events, label), do: Enum.find_index(events, &(&1 == label))

  defp state(%PgQueue.Job{id: msg_id}) do
    case Enum.find(Pgmq.archived(@queue), fn row -> row.msg_id == msg_id end) do
      nil -> if queued_message(msg_id), do: "pending", else: "gone"
      archived -> archived.status
    end
  end

  defp queued_message(msg_id) do
    Enum.find(Pgmq.list(@queue), fn message -> message.msg_id == msg_id end)
  end
end

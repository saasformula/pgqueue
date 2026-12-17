defmodule PgQueue.ProducerTest.BlockingWorker do
  @moduledoc false
  use PgQueue.Worker, queue: :producer_refills, max_attempts: 1

  @impl true
  def perform(%PgQueue.Job{}) do
    send(:pg_queue_producer_test, {:running, self()})

    receive do
      :continue -> :ok
    end
  end
end

defmodule PgQueue.ProducerTest do
  @moduledoc """
  How `PgQueue.Producer` refills the slots its finished jobs give back.
  """
  use PgQueue.QueueCase, async: false

  @moduletag :capture_log

  import PgQueue.Testing, only: [with_testing_mode: 2]

  alias PgQueue.Pgmq
  alias PgQueue.Producer
  alias PgQueue.ProducerTest.BlockingWorker

  @queue :producer_refills

  setup do
    Pgmq.create(@queue)
    Process.register(self(), :pg_queue_producer_test)
    start_supervised!({Task.Supervisor, name: PgQueue.TaskSupervisor})
    start_supervised!({Registry, keys: :unique, name: PgQueue.Registry})
    :ok
  end

  describe "jobs that finish while the producer is busy" do
    test "refill their slots with one read, not one read each" do
      with_testing_mode(:manual, fn ->
        for _ <- 1..6, do: {:ok, _} = PgQueue.insert(BlockingWorker.new(%{}))
      end)

      producer =
        start_supervised!(
          {Producer, queue: @queue, concurrency: 3, poll_interval: 60_000, job_timeout: 60}
        )

      first = for _ <- 1..3, do: assert_running()

      # Hold the producer while all three jobs finish, so their results wait
      # in its inbox together: the state a busy producer is in under load.
      :sys.suspend(producer)
      Enum.each(first, &send(&1, :continue))
      wait_for_results(producer, 3)

      report_reads()
      :sys.resume(producer)

      for _ <- 1..3, do: assert_running()

      # The three jobs above started from one read. Any wake-up still queued
      # behind it is handled before this call returns, so every read the
      # producer made has been reported by now.
      :sys.get_state(producer)

      assert_received {:read, 3}
      refute_received {:read, _}
    end

    test "queue one wake-up between them, not one each" do
      with_testing_mode(:manual, fn ->
        for _ <- 1..6, do: {:ok, _} = PgQueue.insert(BlockingWorker.new(%{}))
      end)

      producer =
        start_supervised!(
          {Producer, queue: @queue, concurrency: 3, poll_interval: 60_000, job_timeout: 60}
        )

      first = for _ <- 1..3, do: assert_running()

      :sys.suspend(producer)
      Enum.each(first, &send(&1, :continue))
      wait_for_results(producer, 3)

      # Every message the producer takes from its inbox from here on comes to
      # this test as a trace.
      :erlang.trace(producer, true, [:receive])

      on_exit(fn ->
        if Process.alive?(producer), do: :erlang.trace(producer, false, [:receive])
      end)

      :sys.resume(producer)

      for _ <- 1..3, do: assert_running()
      :sys.get_state(producer)
      :erlang.trace(producer, false, [:receive])

      assert wake_ups(producer) == 1
    end
  end

  describe "a wake-up from the notifier" do
    test "reads for new messages when no claim is waiting" do
      producer =
        start_supervised!(
          {Producer, queue: @queue, concurrency: 3, poll_interval: 60_000, job_timeout: 60}
        )

      # Its first read, at boot, found the queue empty; the next poll is a
      # minute away.
      :sys.get_state(producer)

      with_testing_mode(:manual, fn ->
        {:ok, _} = PgQueue.insert(BlockingWorker.new(%{}))
      end)

      report_reads()
      send(producer, :notify)

      assert_running()
      assert_received {:read, 3}
    end

    test "adds no read of its own while a claim is waiting" do
      with_testing_mode(:manual, fn ->
        for _ <- 1..6, do: {:ok, _} = PgQueue.insert(BlockingWorker.new(%{}))
      end)

      producer =
        start_supervised!(
          {Producer, queue: @queue, concurrency: 3, poll_interval: 60_000, job_timeout: 60}
        )

      [first | rest] = for _ <- 1..3, do: assert_running()

      # The inbox, once resumed: a result, the notifier's wake-up, then two
      # more results. The first result queues a :claim behind them all, so
      # the wake-up comes up with a claim waiting, and a slot already free.
      :sys.suspend(producer)
      send(first, :continue)
      wait_for_results(producer, 1)
      send(producer, :notify)
      Enum.each(rest, &send(&1, :continue))
      wait_for_results(producer, 3)

      report_reads()
      :sys.resume(producer)

      for _ <- 1..3, do: assert_running()
      :sys.get_state(producer)

      # Reading for the free slot at the wake-up would have left the claim
      # to read again for the other two. The wake-up queues no second claim
      # either, or that one would read again too.
      assert_received {:read, 3}
      refute_received {:read, _}
    end
  end

  # The wake-ups the producer received, from the traces sent to this test:
  # `:claim`, or `:notify`, which it sent itself before wake-ups were
  # coalesced (no notifier runs here).
  defp wake_ups(producer, count \\ 0) do
    receive do
      {:trace, ^producer, :receive, wake_up} when wake_up in [:claim, :notify] ->
        wake_ups(producer, count + 1)

      {:trace, ^producer, :receive, _message} ->
        wake_ups(producer, count)
    after
      0 -> count
    end
  end

  defp assert_running do
    assert_receive {:running, pid}, 5_000
    pid
  end

  # Spins until `count` finished jobs' results sit in the producer's inbox.
  # A result is `{ref, outcome}`; the `:DOWN` that follows it is a 5-tuple.
  defp wait_for_results(producer, count) do
    {:messages, messages} = Process.info(producer, :messages)

    if Enum.count(messages, &match?({ref, _} when is_reference(ref), &1)) >= count do
      :ok
    else
      Process.sleep(5)
      wait_for_results(producer, count)
    end
  end

  # Sends this test `{:read, qty}` for every `pgmq.read` on the queue, from
  # the repo's query telemetry (run in the querying process: the producer).
  defp report_reads do
    id = "pgqueue-producer-test-#{System.unique_integer()}"

    :telemetry.attach(
      id,
      [:pg_queue, :test_repo, :query],
      &__MODULE__.report_read/4,
      %{test: self(), queue: to_string(@queue)}
    )

    on_exit(fn -> :telemetry.detach(id) end)
  end

  @doc false
  def report_read(_event, _measurements, %{query: query, params: [queue, _vt, qty]}, config)
      when queue == config.queue do
    if query =~ "pgmq.read(", do: send(config.test, {:read, qty})
  end

  def report_read(_event, _measurements, _metadata, _config), do: :ok
end

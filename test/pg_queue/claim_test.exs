defmodule PgQueue.ClaimTest.BlockingWorker do
  @moduledoc false
  use PgQueue.Worker, queue: :claims, max_attempts: 3

  # Runs until the test tells it how to end.
  @impl true
  def perform(%PgQueue.Job{}) do
    send(:pg_queue_claim_test, {:running, self()})

    receive do
      {:finish, result} -> result
    end
  end
end

defmodule PgQueue.ClaimTest.UnreachableRepo do
  @moduledoc false
  def query(_sql, _params, _opts), do: raise("unreachable")
end

defmodule PgQueue.ClaimTest do
  @moduledoc """
  Covers how long a claim lasts. A queue's `heartbeat` renews a running job's
  claim for its `job_timeout` more, so the claim lasts as long as the job and
  lapses soon after its runner is gone; and a producer that shuts down
  releases the jobs it was running, so another instance runs them at once,
  without counting the attempt the shutdown cut short.
  """
  use PgQueue.QueueCase, async: false

  @moduletag :capture_log

  import PgQueue.Testing, only: [with_testing_mode: 2]

  alias PgQueue.ClaimTest.BlockingWorker
  alias PgQueue.ClaimTest.UnreachableRepo
  alias PgQueue.LocalQueues
  alias PgQueue.Pgmq
  alias PgQueue.Producer
  alias PgQueue.QueueManager
  alias PgQueue.Queues

  @queue :claims

  setup do
    Pgmq.create(@queue)
    Process.register(self(), :pg_queue_claim_test)
    :ok
  end

  describe "the heartbeat setting" do
    test "an entry's heartbeat is kept, and nil when the entry leaves it out" do
      queues =
        Queues.parse!(
          layouts: [concurrency: 2, job_timeout: 90_000, heartbeat: 20_000],
          mailers: 5,
          wf: [prefix: "wf_", concurrency: 2, job_timeout: 90_000, heartbeat: 20_000]
        )

      heartbeats = for {queue, opts} <- queues.exact, into: %{}, do: {queue, opts[:heartbeat]}
      assert heartbeats == %{layouts: 20_000, mailers: nil}
      assert Queues.prefix_match(queues, "wf_1")[:heartbeat] == 20_000
    end

    test "a heartbeat must be a positive integer" do
      for heartbeat <- [0, -1, 1.5, :infinity, "20s"] do
        assert_raise ArgumentError,
                     ~r/invalid queue entry :layouts: :heartbeat must be a positive integer/,
                     fn -> Queues.parse!(layouts: [concurrency: 1, heartbeat: heartbeat]) end
      end

      assert_raise ArgumentError, ~r/:heartbeat must be a positive integer \(ms\) or nil/, fn ->
        with_config([queues: [default: 1], heartbeat: 0, testing: nil], &PgQueue.child_specs/0)
      end
    end

    test "each producer gets its entry's heartbeat, else the global one" do
      config = [
        queues: [
          layouts: [concurrency: 1, job_timeout: 90_000, heartbeat: 20_000],
          mailers: [concurrency: 1, job_timeout: 90_000],
          wf: [prefix: "wf_", concurrency: 1, heartbeat: 10_000]
        ],
        job_timeout: 60_000,
        heartbeat: 30_000,
        testing: nil
      ]

      assert heartbeats(config) == %{"layouts" => 20_000, "mailers" => 30_000, "wf_1" => 10_000}

      config = Keyword.delete(config, :heartbeat)
      assert heartbeats(config) == %{"layouts" => 20_000, "mailers" => nil, "wf_1" => 10_000}
    end

    test "a heartbeat needs a finite job_timeout longer than it" do
      refused = [
        [queues: [layouts: [concurrency: 1, heartbeat: 20_000]], job_timeout: :infinity],
        [queues: [layouts: [concurrency: 1, job_timeout: 20_000, heartbeat: 20_000]]],
        # pgmq counts whole seconds: a 20.5 s job_timeout claims for 20 s.
        [queues: [layouts: [concurrency: 1, job_timeout: 20_500, heartbeat: 20_000]]],
        [
          queues: [wf: [prefix: "wf_", concurrency: 1, job_timeout: 10_000]],
          heartbeat: 20_000
        ]
      ]

      for config <- refused do
        assert_raise ArgumentError, ~r/its :job_timeout must be finite and longer/, fn ->
          with_config([testing: nil] ++ config, &PgQueue.child_specs/0)
        end
      end

      ok = [
        queues: [layouts: [concurrency: 1, job_timeout: 90_000, heartbeat: 20_000], mailers: 1],
        job_timeout: :infinity,
        testing: nil
      ]

      assert with_config(ok, &PgQueue.child_specs/0) != []
    end
  end

  describe "Pgmq.renew/4" do
    test "hides a claimed message for that many seconds more, from now" do
      job = insert_and_claim(1)

      assert Pgmq.renew(@queue, job.id, 600, claim_of(job))
      assert_in_delta seconds_left(job), 600, 10
    end

    test "leaves a message alone once it was claimed again, or left the queue" do
      job = insert_and_claim(1)

      # Its claim ran out, and another claimer took it.
      :ok = Pgmq.set_vt(@queue, job.id, 0)
      [%{read_ct: 2}] = Pgmq.read(@queue, 30, 1)

      refute Pgmq.renew(@queue, job.id, 600, claim_of(job))
      assert seconds_left(job) <= 30

      assert Pgmq.delete(@queue, job.id)
      refute Pgmq.renew(@queue, job.id, 600, claim_of(job))

      Pgmq.drop(@queue)
      refute Pgmq.renew(@queue, job.id, 600, claim_of(job))
    end
  end

  describe "Pgmq.release/2" do
    test "makes claimed messages visible now, and takes back their claim's attempt" do
      jobs = for _ <- 1..2, do: insert_and_claim(600)

      assert Pgmq.release(@queue, Enum.map(jobs, &release_claim/1)) == 2

      # Claimed again at once, as their first attempt again.
      assert [%{read_ct: 1}, %{read_ct: 1}] = Pgmq.read(@queue, 60, 2)
    end

    test "leaves alone a message claimed again since, and one that left the queue" do
      gone = insert_and_claim(600)
      reclaimed = insert_and_claim(1)

      assert Pgmq.delete(@queue, gone.id)
      :ok = Pgmq.set_vt(@queue, reclaimed.id, 0)
      [%{read_ct: 2}] = Pgmq.read(@queue, 600, 1)

      assert Pgmq.release(@queue, [release_claim(gone), release_claim(reclaimed)]) == 0
      assert [%{read_ct: 2}] = Pgmq.list(@queue)
      assert seconds_left(reclaimed) > 500

      Pgmq.drop(@queue)
      assert Pgmq.release(@queue, [release_claim(reclaimed)]) == 0
    end
  end

  describe "a running job's heartbeat" do
    test "renews its claim while it runs, and stops before its outcome is applied" do
      job = insert_and_claim(1)
      {task, runner} = execute(job)

      assert eventually(fn -> seconds_left(job) > 500 end)

      send(runner, {:finish, {:error, :boom}})
      assert Task.await(task) == :retried

      # The retry's backoff (seconds) stands: no beat lands after it.
      Process.sleep(100)
      assert seconds_left(job) <= 15
    end

    test "dies with its job" do
      job = insert_and_claim(600)

      runner =
        spawn(fn -> PgQueue.execute_claimed(@queue, job, heartbeat: 60_000, claim: 600) end)

      assert_receive {:running, ^runner}, 5_000
      {:links, [heartbeat]} = Process.info(runner, :links)
      ref = Process.monitor(heartbeat)

      Process.exit(runner, :kill)
      assert_receive {:DOWN, ^ref, :process, ^heartbeat, :killed}
    end

    test "logs a renewal that fails, and the next beat tries again" do
      job = insert_and_claim(30)
      PgQueue.Testing.put_repo(UnreachableRepo)
      on_exit(fn -> PgQueue.Testing.put_repo(TestRepo) end)

      {{task, runner}, log} =
        ExUnit.CaptureLog.with_log(fn ->
          started = execute(job)
          Process.sleep(100)
          started
        end)

      assert log =~ "could not renew the claim of msg_id=#{job.id} on claims: unreachable"
      assert Process.alive?(runner)

      PgQueue.Testing.put_repo(TestRepo)
      assert eventually(fn -> seconds_left(job) > 500 end)
      send(runner, {:finish, :ok})
      assert Task.await(task) == :completed
    end

    test "stops renewing a claim that is gone, and the job runs on" do
      job = insert_and_claim(30)
      report_renewals()
      {task, runner} = execute(job)
      assert_receive {:renewal, 1}, 1_000

      assert Pgmq.delete(@queue, job.id)
      assert_receive {:renewal, 0}, 1_000
      refute_receive {:renewal, 0}, 200

      send(runner, {:finish, :ok})
      assert Task.await(task) == :completed
    end
  end

  describe "a producer" do
    setup do
      start_supervised!({Task.Supervisor, name: PgQueue.TaskSupervisor})
      start_supervised!({Registry, keys: :unique, name: PgQueue.Registry})
      :ok
    end

    test "renews its running jobs' claims with the queue's heartbeat" do
      {:ok, %{id: msg_id}} = insert()
      producer = start_producer(job_timeout: 2_000, heartbeat: 20)
      assert_receive {:running, runner}, 5_000

      # Each beat hides it for 2 s from then, so its vt keeps moving on.
      %{vt: first} = message(msg_id)
      assert eventually(fn -> DateTime.after?(message(msg_id).vt, first) end)

      send(runner, {:finish, :ok})
      assert eventually(fn -> :sys.get_state(producer).running == %{} end)
      assert [%{msg_id: ^msg_id, status: "completed"}] = Pgmq.archived(@queue)
    end

    test "releases its running jobs as it shuts down, and notifies the queue" do
      ids = for _ <- 1..2, do: elem(insert(), 1).id
      producer = start_producer(concurrency: 2, job_timeout: 600_000)

      runners =
        for _ <- 1..2 do
          assert_receive {:running, runner}, 5_000
          runner
        end

      refs = Enum.map(runners, &Process.monitor/1)

      report_notifies()

      :ok = stop_supervised({Producer, @queue})
      channel = Pgmq.notify_channel(@queue)
      assert_received {:notified, ^producer, ^channel}

      # Its jobs were stopped before their messages were released, so nothing
      # runs them twice.
      for {ref, runner} <- Enum.zip(refs, runners),
          do: assert_receive({:DOWN, ^ref, :process, ^runner, :killed})

      # Visible at once, and claimed as the same attempt as before.
      claimed = Pgmq.read(@queue, 60, 2)
      assert Enum.sort(Enum.map(claimed, & &1.msg_id)) == Enum.sort(ids)
      assert Enum.all?(claimed, &(&1.read_ct == 1))
    end

    test "leaves a job that finished before it shut down as its outcome left it" do
      {:ok, %{id: msg_id}} = insert()
      producer = start_producer(job_timeout: 600_000)
      assert_receive {:running, runner}, 5_000
      ref = Process.monitor(runner)

      # The job retries, and its reply waits in the producer's mailbox as the
      # producer shuts down.
      :ok = :sys.suspend(producer)
      send(runner, {:finish, {:error, :boom}})
      assert_receive {:DOWN, ^ref, :process, ^runner, :normal}
      :ok = stop_supervised({Producer, @queue})

      assert %{read_ct: 1} = message(msg_id)
      assert seconds_left(msg_id) > 1
    end

    test "leaves its jobs running when it crashes" do
      {:ok, %{id: msg_id}} = insert()
      producer = start_producer(job_timeout: 600_000)
      assert_receive {:running, runner}, 5_000

      ref = Process.monitor(producer)
      # A bug in the producer: its next dispatch raises.
      :sys.replace_state(producer, &%{&1 | concurrency: :broken})
      send(producer, :poll)
      assert_receive {:DOWN, ^ref, :process, ^producer, _crash}

      assert Process.alive?(runner)
      send(runner, {:finish, :ok})
      assert eventually(fn -> Pgmq.archived(@queue) != [] end)
      assert [%{msg_id: ^msg_id, status: "completed"}] = Pgmq.archived(@queue)
    end
  end

  defp insert, do: with_testing_mode(:manual, fn -> PgQueue.insert(BlockingWorker.new(%{})) end)

  defp insert_and_claim(vt_seconds) do
    {:ok, %{id: msg_id}} = insert()
    [message] = Pgmq.read(@queue, vt_seconds, 1)
    assert message.msg_id == msg_id
    {:ok, job} = PgQueue.safe_decode(@queue, message)
    job
  end

  # Runs `job` as a producer's task does, with a beat every 20 ms.
  defp execute(job) do
    task = Task.async(fn -> PgQueue.execute_claimed(@queue, job, heartbeat: 20, claim: 600) end)
    assert_receive {:running, runner}, 5_000
    {task, runner}
  end

  # Sends this test each renewal made from here on, with the rows it touched.
  defp report_renewals do
    on_query(fn test, %{query: query, result: result} ->
      with true <- query =~ "SET vt = clock_timestamp() + ",
           {:ok, %{num_rows: rows}} <- result,
           do: send(test, {:renewal, rows})
    end)
  end

  # Sends this test the channel of each NOTIFY from here on, and its sender.
  defp report_notifies do
    on_query(fn test, %{query: query, params: params} ->
      if query =~ "pg_notify", do: send(test, {:notified, self(), hd(params)})
    end)
  end

  # Runs `fun` on every query, in the process that made it.
  defp on_query(fun) do
    test = self()
    id = {__MODULE__, test}

    :telemetry.attach(
      id,
      [:pg_queue, :test_repo, :query],
      fn _event, _measurements, metadata, _config -> fun.(test, metadata) end,
      nil
    )

    on_exit(fn -> :telemetry.detach(id) end)
  end

  defp claim_of(job), do: [enqueued_at: job.enqueued_at, read_ct: job.attempt]

  defp release_claim(job), do: {job.id, job.enqueued_at, job.attempt}

  defp start_producer(opts) do
    start_supervised!(
      {Producer, Keyword.merge([queue: @queue, concurrency: 1, poll_interval: 60_000], opts)}
    )
  end

  defp message(msg_id), do: Enum.find(Pgmq.list(@queue), &(&1.msg_id == msg_id))

  # Seconds until the message is visible again.
  defp seconds_left(%PgQueue.Job{id: msg_id}), do: seconds_left(msg_id)

  defp seconds_left(msg_id),
    do: DateTime.diff(message(msg_id).vt, DateTime.utc_now(), :millisecond) / 1_000

  defp eventually(fun, attempts \\ 100) do
    cond do
      fun.() -> true
      attempts == 0 -> false
      true -> Process.sleep(20) && eventually(fun, attempts - 1)
    end
  end

  # The heartbeat each queue's producer would get, by way of `child_specs/0`.
  defp heartbeats(config) do
    [opts] =
      with_config(config, fn -> for {LocalQueues, opts} <- PgQueue.child_specs(), do: opts end)

    settings = Map.new(opts)

    for queue <- ["layouts", "mailers", "wf_1"],
        into: %{},
        do: {queue, QueueManager.producer_opts(settings, queue)[:heartbeat]}
  end

  defp with_config(overrides, fun) do
    previous = Application.get_env(:pgqueue, PgQueue, [])
    Application.put_env(:pgqueue, PgQueue, Keyword.merge(previous, overrides))

    try do
      fun.()
    after
      Application.put_env(:pgqueue, PgQueue, previous)
    end
  end
end

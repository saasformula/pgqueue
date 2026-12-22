defmodule PgQueue.QueueNameTest.Echo do
  @moduledoc false
  use PgQueue.Worker, queue: :default

  @impl true
  def perform(%PgQueue.Job{args: args}) do
    send(self(), {:ran, args})
    :ok
  end
end

defmodule PgQueue.QueueNameTest do
  @moduledoc """
  Covers the names pgmq accepts and pgqueue cannot acknowledge jobs under
  (`PgQueue.Pgmq.valid_name?/1`): a job on such a queue would run again each
  time its visibility timeout ended, so the config and the enqueue path refuse
  them.
  """
  use PgQueue.QueueCase, async: false

  import PgQueue.Testing, only: [with_testing_mode: 2]

  alias PgQueue.Cron
  alias PgQueue.Pgmq
  alias PgQueue.Queues
  alias PgQueue.QueueNameTest.Echo

  @too_long String.duplicate("a", 48)
  @invalid ["My_Queue", :My_Queue, "my-queue", "my queue", "1st", "_jobs", "", nil, @too_long]

  describe "the queues: config" do
    test "refuses an exact entry whose name is invalid" do
      for name <- @invalid, value <- [5, 0, [concurrency: 5, fifo: true]] do
        assert_raise ArgumentError,
                     ~r/\Ainvalid queue entry #{Regex.escape(inspect(name))}: .*lowercase letter/,
                     fn -> Queues.parse!([{:default, 10}, {name, value}]) end
      end
    end

    test "refuses a prefix no valid name can start with" do
      for prefix <- ["Wf_", "wf-", "_wf", "1", @too_long] do
        assert_raise ArgumentError,
                     ~r/\Ainvalid queue entry :flows: :prefix .*#{Regex.escape(inspect(prefix))}/,
                     fn -> Queues.parse!(flows: [prefix: prefix, concurrency: 5]) end
      end
    end

    test "leaves a prefix entry's key alone, since it only names the group" do
      assert %{exact: [], prefixes: [{"wf_", _opts}]} =
               Queues.parse!([{"My-Workflows", [prefix: "wf_", concurrency: 5]}])
    end

    test "accepts names up to pgmq's 47 characters" do
      longest = String.duplicate("a", 47)

      assert %{exact: [{:default, _}, {"q2_x", _}, {^longest, _}]} =
               Queues.parse!([{:default, 10}, {"q2_x", 1}, {longest, 1}])
    end
  end

  describe "a job" do
    test "is not built for an invalid queue" do
      for name <- @invalid do
        assert_raise ArgumentError, message(name), fn -> Echo.new(%{}, queue: name) end
      end
    end

    test "is not inserted on an invalid queue, however it was built" do
      Pgmq.create("my-queue")
      job = %{Echo.new(%{}) | queue: "my-queue"}

      for mode <- [:manual, :inline] do
        with_testing_mode(mode, fn ->
          assert_raise ArgumentError, message("my-queue"), fn -> PgQueue.insert(job) end
          assert_raise ArgumentError, message("my-queue"), fn -> PgQueue.insert_all([job]) end
        end)
      end

      refute_received {:ran, _args}
      assert queue_length("my-queue") == 0
    end

    test "on an invalid queue keeps the rest of its insert_all/2 from being enqueued" do
      Enum.each([:default, "My_Queue"], &Pgmq.create/1)
      jobs = [Echo.new(%{"n" => 1}), %{Echo.new(%{"n" => 2}) | queue: "My_Queue"}]

      for mode <- [:manual, :inline] do
        with_testing_mode(mode, fn ->
          assert_raise ArgumentError, message("My_Queue"), fn -> PgQueue.insert_all(jobs) end
        end)
      end

      refute_received {:ran, _args}
      assert queue_length("default") == 0
    end
  end

  describe "a worker" do
    test "does not compile with an invalid queue" do
      assert_raise ArgumentError, message("my-queue"), fn ->
        Code.eval_string("""
        defmodule PgQueue.QueueNameTest.Literal do
          use PgQueue.Worker, queue: "my-queue"
          def perform(_job), do: :ok
        end
        """)
      end
    end

    test "whose queue is an expression is checked when it builds a job" do
      [{worker, _binary}] =
        Code.compile_string("""
        defmodule PgQueue.QueueNameTest.Computed do
          @queue "my-" <> "queue"
          use PgQueue.Worker, queue: @queue
          def perform(_job), do: :ok
        end
        """)

      assert_raise ArgumentError, message("my-queue"), fn -> worker.new(%{}) end
      assert %PgQueue.Job{queue: :default} = worker.new(%{}, queue: :default)
    end
  end

  test "a crontab entry's queue is checked when the scheduler starts" do
    assert_raise ArgumentError, message("my-queue"), fn ->
      Cron.start_link(crontab: [{"* * * * *", Echo, queue: "my-queue"}])
    end
  end

  # Hosts can still reach, and empty, a queue pgqueue refuses to run.
  test "PgQueue.Pgmq still works on a queue with an invalid name" do
    Pgmq.create("my-queue")
    assert {:ok, id} = Pgmq.send("my-queue", %{"n" => 1})
    assert [%{msg_id: ^id, message: %{"n" => 1}}] = Pgmq.read("my-queue", 60, 1)
    assert Pgmq.delete("my-queue", id)
    assert queue_length("my-queue") == 0
  end

  defp message(name), do: ~r/\Ainvalid queue name #{Regex.escape(inspect(name))}: /

  defp queue_length(queue) do
    %{rows: [[length]]} = TestRepo.query!("SELECT queue_length FROM pgmq.metrics($1)", [queue])
    length
  end
end

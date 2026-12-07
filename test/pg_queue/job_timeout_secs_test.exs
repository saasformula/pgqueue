defmodule PgQueue.JobTimeoutSecsTest do
  use PgQueue.QueueCase, async: false

  alias PgQueue.Config
  alias PgQueue.Pgmq
  alias PgQueue.Producer

  @queue :job_timeout_secs_test

  setup do
    Pgmq.create(@queue)
    :ok
  end

  test "Config defaults :job_timeout_secs to :infinite" do
    assert Config.fetch!(:job_timeout_secs) == :infinite
  end

  test "Pgmq.read/3 passes 86_400 for :infinite vt_seconds" do
    {:ok, msg_id} = Pgmq.send(@queue, %{"job" => 1})

    [message] = Pgmq.read(@queue, :infinite, 1)
    last_read_at = last_read_at!(msg_id)

    assert DateTime.diff(message.vt, last_read_at, :millisecond) in 86_399_900..86_400_100
  end

  test "Pgmq.read_grouped_head/3 passes 86_400 for :infinite vt_seconds" do
    {:ok, msg_id} = Pgmq.send(@queue, %{"job" => 1}, headers: %{"x-pgmq-group" => "g1"})

    [message] = Pgmq.read_grouped_head(@queue, :infinite, 1)
    last_read_at = last_read_at!(msg_id)

    assert DateTime.diff(message.vt, last_read_at, :millisecond) in 86_399_900..86_400_100
  end

  test "Producer defaults job_timeout_secs to :infinite" do
    start_supervised!({Task.Supervisor, name: PgQueue.TaskSupervisor})
    start_supervised!({Registry, keys: :unique, name: PgQueue.Registry})

    producer = start_supervised!({Producer, queue: @queue, poll_interval: 60_000})

    assert %{job_timeout_secs: :infinite} = :sys.get_state(producer)
    stop_supervised!({Producer, @queue})
  end

  defp last_read_at!(msg_id) do
    %{rows: [[last_read_at]]} =
      TestRepo.query!(
        "SELECT last_read_at FROM pgmq.#{Pgmq.queue_table(@queue)} WHERE msg_id = $1",
        [msg_id]
      )

    last_read_at
  end
end

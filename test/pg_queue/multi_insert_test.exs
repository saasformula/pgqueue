defmodule PgQueue.MultiInsertTest.Worker do
  @moduledoc false
  use PgQueue.Worker, queue: :multi_jobs

  @impl true
  def perform(_job), do: :ok
end

defmodule PgQueue.MultiInsertTest do
  @moduledoc """
  Covers the `Ecto.Multi` forms of `insert` and `insert_all`: they enqueue in
  the multi's transaction, can build jobs from earlier steps, and leave
  nothing behind when the multi fails.
  """
  use PgQueue.QueueCase, async: false

  import PgQueue.Testing, only: [with_testing_mode: 2]

  alias PgQueue.MultiInsertTest.Worker
  alias PgQueue.Pgmq

  setup do
    Pgmq.create(:multi_jobs)
    :ok
  end

  defp run(multi), do: with_testing_mode(:manual, fn -> TestRepo.transaction(multi) end)

  test "steps enqueue jobs and see earlier changes" do
    multi =
      Ecto.Multi.new()
      |> Ecto.Multi.put(:n, 5)
      |> PgQueue.insert(:one, fn %{n: n} -> Worker.new(%{n: n}) end)
      |> PgQueue.insert_all(:many, [Worker.new(%{n: 6}), Worker.new(%{n: 7})])

    assert {:ok, %{one: %{id: id}, many: [_, _]}} = run(multi)
    assert is_integer(id)

    assert Enum.map(Pgmq.list(:multi_jobs), & &1.message["args"]["n"]) == [5, 6, 7]
  end

  test "a failing multi leaves nothing enqueued" do
    multi =
      Ecto.Multi.new()
      |> PgQueue.insert(:one, Worker.new(%{n: 1}))
      |> PgQueue.insert_all(:many, fn _ -> [Worker.new(%{n: 2})] end)
      |> Ecto.Multi.run(:fail, fn _repo, _changes -> {:error, :nope} end)

    assert {:error, :fail, :nope, _} = run(multi)
    assert Pgmq.list(:multi_jobs) == []
  end
end

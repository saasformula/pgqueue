defmodule PgQueue.Web.DataCase do
  @moduledoc false
  # DB-backed tests: sandboxes the suite's repo, which test_helper.exs has
  # pointed pgqueue at. Queues created in a test roll back with it.
  use ExUnit.CaseTemplate

  alias PgQueue.Pgmq
  alias PgQueue.Web.TestRepo

  using do
    quote do
      import PgQueue.Web.DataCase

      alias PgQueue.Pgmq
      alias PgQueue.Web.TestRepo
      alias PgQueue.Web.TestWorker
    end
  end

  setup tags do
    PgQueue.Testing.put_repo(TestRepo)
    pid = Ecto.Adapters.SQL.Sandbox.start_owner!(TestRepo, shared: not tags[:async])
    on_exit(fn -> Ecto.Adapters.SQL.Sandbox.stop_owner(pid) end)
    # The configured queues (test_helper.exs), as PgQueue.Initializer would
    # create them at boot.
    Enum.each(["web_default", "web_fifo"], &Pgmq.create/1)
    :ok
  end

  @doc "Enqueues a `TestWorker` job with `args` and `new/2` `opts`."
  def enqueue(args \\ %{}, opts \\ []) do
    {:ok, job} = PgQueue.insert(PgQueue.Web.TestWorker.new(args, opts))
    job
  end

  @doc "Claims the next visible message of `queue` the way a producer does."
  def claim(queue \\ "web_default", vt \\ 300) do
    [message] = Pgmq.read(queue, vt, 1)
    message
  end

  @doc """
  Records an outcome for the claimed `message` in worker_logs, stamped with
  the clock (the engine's own row takes `now()`, which inside the sandbox's
  one transaction is before the claim).
  """
  def log(message, kind, queue \\ "web_default") do
    TestRepo.query!(
      "INSERT INTO worker_logs (msg_id, worker, queue, attempt, result_kind, error_kind, inserted_at) " <>
        "VALUES ($1, 'PgQueue.Web.TestWorker', $2, $3, $4, $5, clock_timestamp())",
      [message.msg_id, queue, message.read_ct, kind, if(kind == "error", do: "boom")]
    )
  end

  @doc "Every job of `state` on `queue`, as `PgQueue.Web.Jobs.list/4` lists them."
  def ids(state, queue \\ nil, search \\ ""),
    do: state |> PgQueue.Web.Jobs.list(queue, search, 100) |> Enum.map(& &1.id)
end

defmodule PgQueue.Web.ConnCase do
  @moduledoc false
  # LiveView tests against the suite's endpoint, on the sandboxed repo.
  use ExUnit.CaseTemplate

  using do
    quote do
      use PgQueue.Web.DataCase

      import Phoenix.ConnTest
      import Phoenix.LiveViewTest

      @endpoint PgQueue.Web.TestEndpoint
    end
  end

  setup _tags do
    {:ok, conn: Phoenix.ConnTest.init_test_session(Phoenix.ConnTest.build_conn(), %{})}
  end
end

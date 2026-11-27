defmodule PgQueue.Testing do
  @moduledoc """
  Test helpers for `PgQueue`, covering the slice of `Oban.Testing` most suites
  need: `with_testing_mode/2` to switch a block between inline and manual
  execution, and `assert_enqueued/1` / `refute_enqueued/1` to assert on jobs
  sitting in the pgmq queue.

      import PgQueue.Testing

      with_testing_mode(:manual, fn ->
        {:ok, job} = MyApp.enqueue_something()
        assert_enqueued(worker: MyApp.SomeJob, args: %{id: job.id})
      end)

  These helpers look at jobs still on the queue, so a job's `ack` setting
  does not change what they see before it runs. After it finishes, a job
  enqueued with `ack: :delete` is gone from the queue and leaves no row for
  `PgQueue.Pgmq.archived/1` either — assert on its effects instead.
  """

  import ExUnit.Assertions

  alias PgQueue.Pgmq

  @process_key :pg_queue_testing_mode

  @doc """
  Runs `fun` with the queue testing mode overridden for the current process.

  `:manual` only enqueues jobs (so a test can assert on them); `:inline` runs
  them synchronously at insert time. The previous mode is restored afterwards.
  """
  def with_testing_mode(mode, fun) when mode in [:manual, :inline] do
    previous = Process.get(@process_key)
    Process.put(@process_key, mode)

    try do
      fun.()
    after
      if previous, do: Process.put(@process_key, previous), else: Process.delete(@process_key)
    end
  end

  @doc """
  Asserts at least one enqueued job matches `opts`, returning the matches.

  Supported keys: `:worker`, `:args`, and `:queue` (defaults to `:default`).
  """
  def assert_enqueued(opts) do
    matches = filter_enqueued(opts)

    assert matches != [],
           "Expected a job matching #{inspect(Map.new(opts))} to be enqueued.\n" <>
             "Enqueued on #{queue_of(opts)}: " <>
             inspect(all_enqueued(queue_of(opts)), pretty: true)

    matches
  end

  @doc "Asserts no enqueued job matches `opts`."
  def refute_enqueued(opts) do
    matches = filter_enqueued(opts)

    assert matches == [],
           "Expected no job matching #{inspect(Map.new(opts))}, found #{length(matches)}."

    :ok
  end

  @doc """
  Points pgqueue at `repo` for the rest of the current run.

  `PgQueue.Pgmq` resolves the repo once and memoizes it in `:persistent_term`,
  which is a sound optimization in production — the repo never changes at
  runtime — but it means the *first* suite to touch the queue in a VM fixes the
  repo for every suite after it. Under a single umbrella `mix test`, pgqueue's
  own suite and each host app's suite share that VM, so whichever ran first won
  and the others queried a repo they hold no sandbox checkout on
  (`DBConnection.OwnershipError`).

  Call this from a test case's `setup` so each suite asserts its own repo
  instead of depending on the order the apps happen to run in.
  """
  def put_repo(repo) when is_atom(repo) do
    config = Application.get_env(:pgqueue, PgQueue, [])

    if Keyword.get(config, :repo) != repo do
      Application.put_env(:pgqueue, PgQueue, Keyword.put(config, :repo, repo))
    end

    # Guarded: `persistent_term.put/2` triggers a global scan, so only pay for
    # it when the repo actually changes hands.
    if :persistent_term.get({PgQueue.Pgmq, :repo}, nil) != repo do
      :persistent_term.put({PgQueue.Pgmq, :repo}, repo)
    end

    :ok
  end

  @doc "All enqueued jobs on `queue`, as `PgQueue.Job` structs."
  def all_enqueued(queue \\ :default) do
    Enum.map(Pgmq.list(queue), &PgQueue.decode(queue, &1))
  end

  defp filter_enqueued(opts) do
    queue = queue_of(opts)
    worker = Keyword.get(opts, :worker)
    args = normalize_args(Keyword.get(opts, :args))

    queue
    |> all_enqueued()
    |> Enum.filter(fn job ->
      (is_nil(worker) or job.worker == worker) and
        (is_nil(args) or job.args == args)
    end)
  end

  defp queue_of(opts), do: Keyword.get(opts, :queue, :default)

  defp normalize_args(nil), do: nil
  defp normalize_args(args), do: Jason.decode!(Jason.encode!(args))
end

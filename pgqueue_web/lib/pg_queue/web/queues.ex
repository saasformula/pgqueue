defmodule PgQueue.Web.Queues do
  @moduledoc """
  The queues, for the dashboard: what the config says about each, which
  nodes run it, its job counts, and whether it is paused.

  A queue is any pgmq queue in the database plus any queue the config names
  (created at boot by `PgQueue.Initializer`, so normally both). Its `kind`
  is `:configured` (an exact `queues:` entry), `:discovered` (a runtime
  queue a prefix entry covers, run by `PgQueue.Discovery`) or `:unmanaged`
  (in the database, but no entry runs it).

  `nodes` are the connected nodes with a producer for the queue, asked over
  distributed Erlang (`PgQueue.Producer.running_queues/0`); a node that does
  not answer in time is left out.

  Pausing needs pgqueue's `PgQueue.pause_queue/1`, `resume_queue/1` and
  `paused_queues/0`. On a pgqueue without them, `pausable?/0` is false and
  `paused` is `nil`.
  """

  alias PgQueue.Config
  alias PgQueue.Web.Jobs

  @node_timeout 2_000

  @type queue :: %{
          name: String.t(),
          kind: :configured | :discovered | :unmanaged,
          concurrency: non_neg_integer() | nil,
          fifo: boolean(),
          poll_interval: pos_integer() | nil,
          job_timeout: pos_integer() | :infinity | nil,
          nodes: [node()],
          paused: boolean() | nil,
          counts: %{String.t() => non_neg_integer()}
        }

  @doc "Every queue, sorted by name."
  @spec list() :: [queue()]
  def list do
    config = PgQueue.Queues.parse!(Config.fetch!(:queues))
    configured = Enum.map(config.exact, fn {name, _opts} -> to_string(name) end)
    names = Enum.uniq(Jobs.queues() ++ configured) |> Enum.sort()
    counts = Jobs.counts(names)
    running = running_queues()
    paused = paused_queues()

    globals = %{
      poll_interval: Config.fetch!(:poll_interval),
      job_timeout: Config.fetch!(:job_timeout)
    }

    Enum.map(names, fn name ->
      {kind, opts} = entry(config, name)

      %{
        name: name,
        kind: kind,
        concurrency: opts[:concurrency],
        fifo: Keyword.get(opts, :fifo, false),
        poll_interval:
          if(kind == :unmanaged, do: nil, else: opts[:poll_interval] || globals.poll_interval),
        job_timeout:
          if(kind == :unmanaged, do: nil, else: opts[:job_timeout] || globals.job_timeout),
        nodes: for({node, queues} <- running, name in queues, do: node),
        paused: paused && MapSet.member?(paused, name),
        counts: Map.get(counts, name, Map.new(Jobs.states(), &{&1, 0}))
      }
    end)
  end

  defp entry(config, name) do
    cond do
      opts = exact_opts(config, name) -> {:configured, opts}
      opts = PgQueue.Queues.prefix_match(config, name) -> {:discovered, opts}
      true -> {:unmanaged, []}
    end
  end

  defp exact_opts(%{exact: exact}, name) do
    Enum.find_value(exact, fn {key, opts} -> to_string(key) == name && opts end)
  end

  # `{node, [queue]}` for every node that answers.
  defp running_queues do
    nodes = [node() | Node.list()]

    nodes
    |> :erpc.multicall(PgQueue.Producer, :running_queues, [], @node_timeout)
    |> Enum.zip(nodes)
    |> Enum.flat_map(fn
      {{:ok, queues}, node} -> [{node, Enum.map(queues, &to_string/1)}]
      {_error, _node} -> []
    end)
  end

  @doc "Whether this pgqueue can pause queues."
  @spec pausable?() :: boolean()
  def pausable? do
    Code.ensure_loaded?(PgQueue) and function_exported?(PgQueue, :pause_queue, 1) and
      function_exported?(PgQueue, :resume_queue, 1) and
      function_exported?(PgQueue, :paused_queues, 0)
  end

  defp paused_queues do
    if pausable?(), do: MapSet.new(apply(PgQueue, :paused_queues, [])), else: nil
  end

  @doc "Pauses `queue` on every node; `{:error, :unsupported}` without `pausable?/0`."
  @spec pause(String.t()) :: :ok | {:error, term()}
  def pause(queue), do: call(:pause_queue, queue)

  @doc "Resumes `queue` on every node; `{:error, :unsupported}` without `pausable?/0`."
  @spec resume(String.t()) :: :ok | {:error, term()}
  def resume(queue), do: call(:resume_queue, queue)

  # Called with apply/3: these functions are not in every pgqueue this
  # compiles against.
  defp call(function, queue) do
    if pausable?(), do: apply(PgQueue, function, [queue]), else: {:error, :unsupported}
  end
end

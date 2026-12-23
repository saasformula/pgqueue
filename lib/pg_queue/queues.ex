defmodule PgQueue.Queues do
  @moduledoc false

  # The `queues:` config, parsed. An entry is `<queue_name>: concurrency` or
  # `<queue_name>: [concurrency: n, fifo: bool, poll_interval: ms,
  # job_timeout: ms, heartbeat: ms]` (`job_timeout` may also be `:infinity`).
  # An entry's `poll_interval`, `job_timeout` and `heartbeat` override the
  # global ones, and are `nil` when it leaves them out. An entry whose options
  # carry `prefix:` is a prefix entry: its key is just a name for the group,
  # and it covers every queue whose name starts with the prefix
  # (`workflows: [prefix: "wf_", concurrency: 5]`). Exact entries are started
  # at boot by `PgQueue.QueueManager`; the queues of prefix entries once
  # `PgQueue.Discovery` finds them. An exact entry wins over any prefix entry,
  # and the longest prefix wins between prefix entries.

  alias PgQueue.Pgmq

  # `PgQueue.Pgmq.valid_name?/1` in words.
  @name_rule "a lowercase letter, then lowercase letters, digits and _, 47 characters at most"

  @type opts :: [
          concurrency: non_neg_integer(),
          fifo: boolean(),
          poll_interval: pos_integer() | nil,
          job_timeout: pos_integer() | :infinity | nil,
          heartbeat: pos_integer() | nil
        ]
  @type t :: %{exact: [{atom() | String.t(), opts()}], prefixes: [{String.t(), opts()}]}

  @doc false
  @spec parse!([{atom() | String.t(), non_neg_integer() | keyword()}]) :: t()
  def parse!(entries) do
    {prefixes, exact} =
      Enum.split_with(entries, fn {_key, value} ->
        is_list(value) and Keyword.has_key?(value, :prefix)
      end)

    prefixes =
      prefixes
      |> Enum.map(fn {key, value} -> {key, prefix!(key, value), normalize!(key, value)} end)
      |> tap(&reject_shared_prefixes!/1)
      |> Enum.map(fn {_key, prefix, opts} -> {prefix, opts} end)
      # Longest first, so the first prefix that matches is the most specific.
      |> Enum.sort_by(fn {prefix, _opts} -> byte_size(prefix) end, :desc)

    exact = Enum.map(exact, fn {key, value} -> {exact_name!(key), normalize!(key, value)} end)

    %{exact: exact, prefixes: prefixes}
  end

  @doc false
  @spec exact?(t(), String.t()) :: boolean()
  def exact?(queues, queue), do: exact_entry(queues, queue) != nil

  @doc false
  # The exact entry for the queue named `queue`, under the key it was given.
  @spec exact_entry(t(), String.t()) :: {atom() | String.t(), opts()} | nil
  def exact_entry(%{exact: exact}, queue),
    do: Enum.find(exact, fn {name, _opts} -> to_string(name) == queue end)

  @doc false
  # The options of an entry that sets none.
  @spec default_opts() :: opts()
  def default_opts, do: normalize!(nil, [])

  @doc false
  # The options `PgQueue.start_queue/2` takes: an entry's, each checked, since
  # a mistake would otherwise crash the producer, not the caller.
  @spec validate_start_opts!(keyword()) :: :ok
  def validate_start_opts!(opts) do
    Enum.each(opts, fn {key, value} ->
      unless valid_start_opt?(key, value) do
        raise ArgumentError, "invalid option for start_queue/2: #{inspect([{key, value}])}"
      end
    end)
  end

  defp valid_start_opt?(:concurrency, value), do: is_integer(value) and value >= 0
  defp valid_start_opt?(:fifo, value), do: is_boolean(value)
  defp valid_start_opt?(:poll_interval, value), do: is_integer(value) and value > 0

  defp valid_start_opt?(:job_timeout, value),
    do: value == :infinity or (is_integer(value) and value > 0)

  defp valid_start_opt?(:heartbeat, value), do: is_integer(value) and value > 0
  defp valid_start_opt?(_key, _value), do: false

  @doc false
  @spec prefix_match(t(), String.t()) :: opts() | nil
  def prefix_match(%{prefixes: prefixes}, queue) do
    Enum.find_value(prefixes, fn {prefix, opts} -> String.starts_with?(queue, prefix) && opts end)
  end

  @doc false
  @spec validate_name!(term()) :: Pgmq.queue()
  def validate_name!(queue) do
    if valid_name?(queue) do
      queue
    else
      raise ArgumentError, "invalid queue name #{inspect(queue)}: expected #{@name_rule}"
    end
  end

  defp valid_name?(queue),
    do: (is_atom(queue) or is_binary(queue)) and Pgmq.valid_name?(queue)

  defp exact_name!(key) do
    if valid_name?(key) do
      key
    else
      raise ArgumentError,
            "invalid queue entry #{inspect(key)}: a queue's name must be #{@name_rule}"
    end
  end

  # What a valid name starts with is itself a valid name, so a prefix that is
  # not one would match no queue `PgQueue.Discovery` runs.
  defp prefix!(key, value) do
    prefix = Keyword.fetch!(value, :prefix)

    cond do
      not is_binary(prefix) or prefix == "" ->
        raise ArgumentError,
              "invalid queue entry #{inspect(key)}: :prefix must be a non-empty string, got: #{inspect(prefix)}"

      not valid_name?(prefix) ->
        raise ArgumentError,
              "invalid queue entry #{inspect(key)}: :prefix must start a valid queue name " <>
                "(#{@name_rule}), got: #{inspect(prefix)}"

      true ->
        prefix
    end
  end

  # Two entries with one prefix would leave which options apply to chance.
  defp reject_shared_prefixes!(prefixes) do
    prefixes
    |> Enum.group_by(fn {_key, prefix, _opts} -> prefix end, fn {key, _prefix, _opts} -> key end)
    |> Enum.each(fn
      {_prefix, [_one]} ->
        :ok

      {prefix, keys} ->
        raise ArgumentError,
              "queue entries #{Enum.map_join(keys, ", ", &inspect/1)} share the prefix #{inspect(prefix)}"
    end)
  end

  # A concurrency of 0 is a queue this instance provisions, notifies and
  # prunes but never claims from (an enqueue-only node).
  defp normalize!(_key, concurrency) when is_integer(concurrency) and concurrency >= 0,
    do: [
      concurrency: concurrency,
      fifo: false,
      poll_interval: nil,
      job_timeout: nil,
      heartbeat: nil
    ]

  defp normalize!(key, opts) when is_list(opts) do
    [
      concurrency: Keyword.get(opts, :concurrency, 1),
      fifo: Keyword.get(opts, :fifo, false),
      poll_interval: Keyword.get(opts, :poll_interval),
      job_timeout: job_timeout!(key, Keyword.get(opts, :job_timeout)),
      heartbeat: heartbeat!(key, Keyword.get(opts, :heartbeat))
    ]
  end

  defp normalize!(key, value) do
    raise ArgumentError,
          "invalid queue entry #{inspect(key)}: expected a concurrency (0 or more) or a keyword list, got: #{inspect(value)}"
  end

  # How long a job the queue claims stays hidden from other claimers (see
  # `PgQueue.Producer`); `nil` leaves the global `job_timeout` in force.
  defp job_timeout!(_key, nil), do: nil
  defp job_timeout!(_key, :infinity), do: :infinity
  defp job_timeout!(_key, ms) when is_integer(ms) and ms > 0, do: ms

  defp job_timeout!(key, timeout) do
    raise ArgumentError,
          "invalid queue entry #{inspect(key)}: :job_timeout must be a positive integer (ms) or :infinity, got: #{inspect(timeout)}"
  end

  # How often a running job renews its claim (see `PgQueue.Heartbeat`); `nil`
  # leaves the global `heartbeat` in force.
  defp heartbeat!(_key, nil), do: nil
  defp heartbeat!(_key, ms) when is_integer(ms) and ms > 0, do: ms

  defp heartbeat!(key, heartbeat) do
    raise ArgumentError,
          "invalid queue entry #{inspect(key)}: :heartbeat must be a positive integer (ms), got: #{inspect(heartbeat)}"
  end

  @doc false
  # Raises unless every queue's claim outlasts the time between two of its
  # renewals: a queue with a `heartbeat`, its own or the global one, needs a
  # `job_timeout` that is finite and longer than it. Otherwise the claim
  # would lapse between two beats, and another claimer would take a job
  # that is still running.
  @spec check_heartbeats!(t(), keyword()) :: :ok
  def check_heartbeats!(%{exact: exact, prefixes: prefixes}, config) do
    global = config[:heartbeat]

    unless is_nil(global) or (is_integer(global) and global > 0) do
      raise ArgumentError,
            ":heartbeat must be a positive integer (ms) or nil, got: #{inspect(global)}"
    end

    Enum.each(exact ++ prefixes, fn {key, opts} ->
      heartbeat = opts[:heartbeat] || global
      job_timeout = opts[:job_timeout] || config[:job_timeout]

      with {:error, why} <- check_heartbeat(heartbeat, job_timeout),
           do: raise(ArgumentError, "queue entry #{inspect(key)} #{why}")
    end)
  end

  @doc false
  # The same check, of one queue's settings.
  @spec check_heartbeat(pos_integer() | nil, pos_integer() | :infinity) ::
          :ok | {:error, String.t()}
  def check_heartbeat(nil, _job_timeout), do: :ok

  def check_heartbeat(heartbeat, job_timeout) do
    if job_timeout != :infinity and heartbeat < claim_seconds(job_timeout) * 1_000 do
      :ok
    else
      {:error,
       "renews its claim every #{heartbeat}ms, so its :job_timeout must be finite and " <>
         "longer than that, got: #{inspect(job_timeout)}"}
    end
  end

  @doc false
  # The seconds a claim hides a job for: its queue's `job_timeout`, in whole
  # seconds as pgmq counts them (at least one), and 3 days for `:infinity`.
  @spec claim_seconds(pos_integer() | :infinity) :: pos_integer()
  def claim_seconds(:infinity), do: 3 * 86_400
  def claim_seconds(ms), do: max(1, div(ms, 1_000))
end

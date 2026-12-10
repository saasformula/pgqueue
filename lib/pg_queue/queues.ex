defmodule PgQueue.Queues do
  @moduledoc false

  # The `queues:` config, parsed. An entry is `<queue_name>: concurrency` or
  # `<queue_name>: [concurrency: n, fifo: bool, poll_interval: ms,
  # job_timeout: ms]`
  # (`job_timeout` may also be `:infinity`). An entry's `poll_interval` and
  # `job_timeout` override the global ones, and are `nil` when it leaves them
  # out. An entry whose options carry `prefix:` is a prefix entry: its key is
  # just a name for the group, and it covers every queue whose name starts
  # with the prefix (`workflows: [prefix: "wf_", concurrency: 5]`). Exact
  # entries are started at boot by `PgQueue.child_specs/0`; prefix entries by
  # `PgQueue.Discovery`, which asks `prefix_match/2` for a queue's options. An
  # exact entry wins over any prefix entry, and the longest prefix wins
  # between prefix entries.

  @type opts :: [
          concurrency: non_neg_integer(),
          fifo: boolean(),
          poll_interval: pos_integer() | nil,
          job_timeout: pos_integer() | :infinity | nil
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

    exact = Enum.map(exact, fn {key, value} -> {key, normalize!(key, value)} end)

    %{exact: exact, prefixes: prefixes}
  end

  @doc false
  @spec exact?(t(), String.t()) :: boolean()
  def exact?(%{exact: exact}, queue),
    do: Enum.any?(exact, fn {name, _} -> to_string(name) == queue end)

  @doc false
  @spec prefix_match(t(), String.t()) :: opts() | nil
  def prefix_match(%{prefixes: prefixes}, queue) do
    Enum.find_value(prefixes, fn {prefix, opts} -> String.starts_with?(queue, prefix) && opts end)
  end

  defp prefix!(key, value) do
    case Keyword.fetch!(value, :prefix) do
      prefix when is_binary(prefix) and prefix != "" ->
        prefix

      other ->
        raise ArgumentError,
              "invalid queue entry #{inspect(key)}: :prefix must be a non-empty string, got: #{inspect(other)}"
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
    do: [concurrency: concurrency, fifo: false, poll_interval: nil, job_timeout: nil]

  defp normalize!(key, opts) when is_list(opts) do
    [
      concurrency: Keyword.get(opts, :concurrency, 1),
      fifo: Keyword.get(opts, :fifo, false),
      poll_interval: Keyword.get(opts, :poll_interval),
      job_timeout: job_timeout!(key, Keyword.get(opts, :job_timeout))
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
end

defmodule PgQueue.Queues do
  @moduledoc false

  # The `queues:` config, parsed. An entry is `name: concurrency` or
  # `name: [concurrency: n, fifo: bool, poll_interval: ms]`; a key ending in
  # `*` is a prefix entry, covering every queue whose name starts with what
  # comes before the `*` (`"wf_*": 5`). Exact entries are started at boot by
  # `PgQueue.child_specs/0`; prefix entries by `PgQueue.Discovery`, which asks
  # `prefix_match/2` for a queue's options. An exact entry wins over any prefix
  # entry, and the longest prefix wins between prefix entries.

  @type opts :: [
          concurrency: non_neg_integer(),
          fifo: boolean(),
          poll_interval: pos_integer() | nil
        ]
  @type t :: %{exact: [{atom() | String.t(), opts()}], prefixes: [{String.t(), opts()}]}

  @doc false
  @spec parse!([{atom() | String.t(), non_neg_integer() | keyword()}]) :: t()
  def parse!(entries) do
    {prefixes, exact} =
      entries
      |> Enum.map(fn {key, value} -> {key, normalize!(key, value)} end)
      |> Enum.split_with(fn {key, _opts} -> prefix_key?(key) end)

    prefixes =
      prefixes
      |> Enum.map(fn {key, opts} -> {key |> to_string() |> String.trim_trailing("*"), opts} end)
      # Longest first, so the first prefix that matches is the most specific.
      |> Enum.sort_by(fn {prefix, _opts} -> byte_size(prefix) end, :desc)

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

  defp prefix_key?(key) do
    key = to_string(key)

    case String.split(key, "*") do
      [_name] ->
        false

      [_prefix, ""] ->
        true

      _star_elsewhere ->
        raise ArgumentError,
              "invalid queue entry #{inspect(key)}: a `*` may only end a prefix entry, as in \"wf_*\""
    end
  end

  # A concurrency of 0 is a queue this instance provisions, notifies and
  # prunes but never claims from (an enqueue-only node).
  defp normalize!(_key, concurrency) when is_integer(concurrency) and concurrency >= 0,
    do: [concurrency: concurrency, fifo: false, poll_interval: nil]

  defp normalize!(_key, opts) when is_list(opts) do
    [
      concurrency: Keyword.get(opts, :concurrency, 1),
      fifo: Keyword.get(opts, :fifo, false),
      poll_interval: Keyword.get(opts, :poll_interval)
    ]
  end

  defp normalize!(key, value) do
    raise ArgumentError,
          "invalid queue entry #{inspect(key)}: expected a concurrency (0 or more) or a keyword list, got: #{inspect(value)}"
  end
end

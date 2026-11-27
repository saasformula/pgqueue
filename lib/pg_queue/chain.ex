defmodule PgQueue.Chain do
  @moduledoc """
  Run related `PgQueue` jobs strictly one-after-another — the pgmq-backed
  counterpart of Oban Pro's chained execution, with no Oban involved.

  Where a workflow (see pgmq_workflow) wires up *specific* jobs with explicit
  dependencies, a chain serializes an open-ended *stream* of independently
  enqueued jobs that share an attribute. A job will not run while any
  **earlier** job in its chain (lower pgmq `msg_id` on the same queue) is still
  pending, which guarantees ordering regardless of scheduling, retries, or
  queue concurrency.

  ## Defining a chained worker

      defmodule MyApp.SyncAccount do
        use PgQueue.Chain, queue: :webhooks, chain: [by: [args: :account_id]]

        @impl PgQueue.Chain
        def process(%PgQueue.Job{args: %{"account_id" => id}}) do
          MyApp.sync(id)
        end
      end

  A worker implements `c:process/1` instead of `c:PgQueue.Worker.perform/1` and
  is enqueued exactly like any other job:

      %{account_id: 42, event: "updated"}
      |> MyApp.SyncAccount.new()
      |> PgQueue.insert()

  Two `SyncAccount` jobs for account `42` always run in insertion order; jobs
  for different accounts run concurrently.

  ## Partitioning — the `:chain` option

  A chain is always scoped to the **same worker** and **same queue**. The
  `:by` key narrows it further:

    * `by: :worker` — one chain per worker+queue (the default when `:chain` is
      omitted).
    * `by: [args: :account_id]` — one chain per `account_id`.
    * `by: [args: [:account_id, :cohort]]` — partition by several args keys.
    * `by: [meta: :source_id]` — partition by a `meta` key.

  Partition values are matched by jsonb containment: a job whose args carry an
  explicit `nil` chains with other explicit-`nil` jobs, but a job **missing**
  the partition key altogether joins no partition and runs unchained.

  ## Behaviour on failure

  By default a `cancelled` or `discarded` predecessor is treated as "done" and
  the chain moves on (`:ignore`). Set the policy to `:hold` to stop the chain
  until that job is resolved (retried via `PgQueue.Pgmq.requeue_archived/3` or
  deleted from the archive):

      use PgQueue.Chain,
        chain: [by: [args: :account_id], on_cancelled: :hold, on_discarded: :hold]

  A hold reads the predecessor's archived record, so it needs the default
  `ack: :archive`: a chained worker cannot combine `ack: :delete` with a
  `:hold` policy (it fails to compile), and a single job enqueued with
  `ack: :delete` leaves no record to hold on — the chain moves past it as
  under `:ignore`.

  ## How it works (and how it differs from Oban Pro)

  Ordering is enforced at **execution**: a job looks for any earlier message
  (lower `msg_id`) on the same queue with the same worker and partition values
  that is still queued (or, per the `:hold` policies, archived as
  `cancelled`/`discarded`). If one exists it snoozes until that predecessor
  could next change state (see `PgQueue.Snooze` — never less than `:wait`
  seconds, default `#{5}`), so a successor behind a job scheduled for tomorrow
  snoozes once, not thousands of times. Because the gate reads the queue
  *table* — not message visibility — the reordering hazards pgmq documents for
  plain reads (retry backoffs, visibility-timeout expiry, delays) cannot let a
  successor overtake its predecessor. Snoozes cost no retry attempts (pgmq's
  `read_ct` is rolled back). Oban Pro holds jobs at the engine level for the
  same effect without polling.

  ## FIFO queues — strict ordering at claim time too

  Chained jobs are stamped with pgmq's `x-pgmq-group` header (one group per
  worker+partition). On a queue configured `fifo: true` (see `PgQueue`), the
  producer claims via `PgQueue.Pgmq.read_grouped_head/3` — at most one in-flight
  message per group, later messages never even claimed while an earlier one is
  pending — matching [pgmq's FIFO queues](https://pgmq.github.io/pgmq/latest/fifo-queues/).
  The execution gate stays on as the `:hold`-policy layer and as the ordering
  backstop on non-fifo queues, where blocked successors are claimed and
  re-snoozed instead. Ordering is by `msg_id`, i.e. enqueue order — concurrent
  insert transactions have no defined order between them (as with any queue).

  One sizing note: jobs *missing* a partition key share one claim group per
  worker on a fifo queue (pgmq groups cannot express "ungrouped"), though the
  gate still runs them without mutual blocking.

  ## Options

  Passed to `use PgQueue.Chain` (`:queue`, `:max_attempts` and the other
  `PgQueue.Worker` options, such as `:ack`, are forwarded to
  `use PgQueue.Worker`):

    * `:chain` — a keyword list configuring the chain: `:by`, `:on_cancelled`,
      `:on_discarded`. `:by` accepts `:worker`, `[args: key | keys]`,
      `[meta: key | keys]`, or a combination.
    * `:wait` — floor, in seconds, for the snooze between checks. Default `5`.
  """

  alias PgQueue.Job
  alias PgQueue.Pgmq
  alias PgQueue.Snooze

  @default_wait 5

  @callback process(job :: Job.t()) :: PgQueue.Worker.result()

  @doc false
  defmacro __using__(opts) do
    {chain_opts, worker_opts} = Keyword.split(opts, [:chain, :wait])
    validate_hold_ack!(chain_opts, worker_opts)

    quote location: :keep do
      use PgQueue.Worker, unquote(worker_opts)

      @behaviour PgQueue.Chain

      @__chain_opts__ unquote(chain_opts)

      # PgQueue.insert/2 stamps this as the message's `x-pgmq-group`, so fifo
      # queues claim the chain strictly in order.
      @doc false
      def __chain_group__(%PgQueue.Job{} = job) do
        PgQueue.Chain.__group__(__MODULE__, job, @__chain_opts__)
      end

      @impl PgQueue.Worker
      def perform(%PgQueue.Job{} = job) do
        PgQueue.Chain.__perform__(__MODULE__, job, @__chain_opts__)
      end
    end
  end

  # A `:hold` policy finds terminal predecessors in the archive, which a
  # deleted message never reaches — the combination would silently ignore.
  defp validate_hold_ack!(chain_opts, worker_opts) do
    if Keyword.get(worker_opts, :ack) == :delete and
         holding_statuses(Keyword.get(chain_opts, :chain, [])) != [] do
      raise ArgumentError,
            "PgQueue.Chain: an :on_cancelled/:on_discarded :hold policy needs archived " <>
              "predecessors, so it cannot be combined with ack: :delete"
    end
  end

  @doc false
  @spec __group__(module(), Job.t(), keyword()) :: String.t()
  def __group__(module, %Job{} = job, opts) do
    partition_values =
      opts
      |> Keyword.get(:chain, [])
      |> Keyword.get(:by)
      |> parse_by()
      |> Enum.flat_map(fn {source, keys} ->
        Enum.map(keys, fn key ->
          # Jason-encoded so values serialize stably and types don't collide
          # (42 vs "42"), matching the containment semantics of the gate.
          "#{source}.#{key}=#{Jason.encode!(value_at(job, source, key))}"
        end)
      end)

    Enum.join([to_string(module) | partition_values], "|")
  end

  @doc false
  @spec __perform__(module(), Job.t(), keyword()) :: PgQueue.Worker.result()
  def __perform__(module, %Job{} = job, opts) do
    chain = Keyword.get(opts, :chain, [])
    floor = Keyword.get(opts, :wait, @default_wait)

    case block_status(job, chain, floor) do
      :clear ->
        module.process(job)

      {:blocked, seconds} ->
        {:snooze, seconds}
    end
  end

  # Returns `:clear`, or `{:blocked, seconds}` where `seconds` snoozes until the
  # earliest blocking predecessor could next change state — so a successor
  # behind a far-future job snoozes once rather than every `floor` seconds.
  defp block_status(%Job{} = job, chain, floor) do
    match = partition_match(job, Keyword.get(chain, :by))

    pending = Pgmq.queued_matching(job.queue, match, before: job.id)
    held = held_predecessors(job, match, chain)

    cond do
      pending == [] and held == [] -> :clear
      pending == [] -> {:blocked, floor}
      true -> {:blocked, Snooze.until_ready(pending, floor)}
    end
  end

  # Terminal predecessors only block under a `:hold` policy; they will never
  # change state on their own, so the snooze falls back to the floor.
  defp held_predecessors(job, match, chain) do
    case holding_statuses(chain) do
      [] ->
        []

      statuses ->
        Pgmq.archived_matching(job.queue, match, before: job.id, status: statuses)
    end
  end

  defp holding_statuses(chain) do
    []
    |> hold("cancelled", Keyword.get(chain, :on_cancelled, :ignore))
    |> hold("discarded", Keyword.get(chain, :on_discarded, :ignore))
  end

  defp hold(statuses, status, :hold), do: [status | statuses]
  defp hold(statuses, _status, _ignore), do: statuses

  # --- Partitioning -------------------------------------------------------

  # The jsonb containment fragment identifying this job's chain: same worker,
  # plus the configured args/meta key values taken from the job itself.
  defp partition_match(%Job{} = job, by) do
    by
    |> parse_by()
    |> Enum.reduce(%{"worker" => to_string(job.worker)}, fn {source, keys}, match ->
      values = Map.new(keys, fn key -> {to_string(key), value_at(job, source, key)} end)
      Map.update(match, source_key(source), values, &Map.merge(&1, values))
    end)
  end

  defp parse_by(nil), do: []
  defp parse_by(:worker), do: []
  defp parse_by(spec) when is_list(spec), do: Enum.flat_map(spec, &parse_part/1)

  defp parse_part(:worker), do: []
  defp parse_part({source, keys}) when source in [:args, :meta], do: [{source, List.wrap(keys)}]

  defp source_key(:args), do: "args"
  defp source_key(:meta), do: "meta"

  defp value_at(%Job{args: args}, :args, key), do: Map.get(args, to_string(key))
  defp value_at(%Job{meta: meta}, :meta, key), do: Map.get(meta, to_string(key))
end

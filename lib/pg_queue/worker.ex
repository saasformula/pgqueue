defmodule PgQueue.Worker do
  @moduledoc """
  Behaviour and `use` macro for background jobs, mirroring `Oban.Worker`.

      defmodule MyApp.EmailJob do
        use PgQueue.Worker, queue: :mailers, max_attempts: 5

        @impl true
        def perform(%PgQueue.Job{args: %{"user_id" => id}}), do: ...
      end

  `perform/1` returns one of:

    * `:ok` / `{:ok, _}`   — success; the job is archived as `completed`
    * `{:cancel, reason}`  — do not retry; archived as `cancelled`
    * `{:error, reason}`, or the function raises/exits — retried with backoff until
      `max_attempts` is reached, then archived as `discarded`
    * `{:snooze, seconds}` — rescheduled `seconds` later without consuming an attempt

  A job gives up on itself with `{:cancel, reason}`; `discarded` is for the jobs
  the queue gives up on. Returning `{:discard, reason}` is deprecated, as in
  Oban: it logs a warning and cancels the job.

  `use` also defines `new/1,2`, which builds an unsaved `PgQueue.Job` to enqueue
  with `PgQueue.insert/1`. A `:queue` that is not a valid name (see "Queue
  names" in `PgQueue`) raises an `ArgumentError`.

  ## Retries and timeouts

  A failed attempt is retried after `backoff/1` seconds — exponential with
  jitter, shaped by the `:backoff` option:

      use PgQueue.Worker, backoff: [initial: 1, factor: 2, max: 60, jitter: false]

  `initial` (default `5`) seconds before the first retry, multiplied by
  `factor` (`2`) per attempt up to `max` (`300`), plus up to `initial` random
  seconds when `jitter` (`true`). Or define `backoff/1` outright, as with Oban.

  `timeout: ms` (or a `timeout/1` definition) bounds each attempt: past it the
  run is killed and fails with `{:error, {:timeout, ms}}`, retried or discarded
  like any failure. Keep it below the queue's `job_timeout` (the visibility
  timeout), or the message is claimed again while the first run still goes.
  Default `:infinity`.

  A worker can also define `on_cancel/2`, called when a job cancels itself, and
  `on_discard/2`, called when the queue gives up on one. Each runs right before
  the message is archived (see the callbacks).

  ## Acknowledgement

  `:ack` decides what happens to a completed job's message:

    * `:archive` (default) — moved to the queue's archive as `completed`,
      listed by `PgQueue.Pgmq.archived/1` until `prune_max_age` trims it.
    * `:delete` — deleted; nothing is kept.
    * `:ignore` — left alone, for a worker that deletes its message in the
      transaction that records its work. A message the worker didn't delete
      is delivered again when its visibility timeout runs out.

  Set it on the worker or per job:

      use PgQueue.Worker, queue: :events, ack: :delete
      MyWorker.new(args, ack: :archive)

  A cancelled or discarded job, including one that used up its
  `max_attempts` and a message that cannot be decoded, is always archived
  with its outcome. The setting travels in the message, so the queue needs no
  worker module to apply it.

  ## Unique jobs

  `unique:` keeps a job from being enqueued while another with the same key
  counts — Oban's option of the same name, enforced by an index on the
  queue's table:

      use PgQueue.Worker, queue: :sync, unique: [period: :infinity, states: :incomplete]

      # or per job, replacing the worker's (`unique: false` turns it off):
      MyWorker.new(args, unique: [keys: [:account_id], period: 300])

  `PgQueue.insert/2` then returns the job with `conflict?: true` and the id
  of the job that holds the key. See `PgQueue.Unique` for the options and
  what counts.
  """

  alias PgQueue.Job
  alias PgQueue.Queues

  @type result ::
          :ok
          | {:ok, term()}
          | {:cancel, term()}
          | {:error, term()}
          | {:snooze, non_neg_integer()}

  @callback perform(Job.t()) :: result()

  @doc "Seconds to wait before retrying the job's failed attempt (`job.attempt`)."
  @callback backoff(Job.t()) :: non_neg_integer()

  @doc "How long an attempt may run, in milliseconds, or `:infinity`."
  @callback timeout(Job.t()) :: timeout()

  @doc """
  Called when the job returns `{:cancel, reason}`, right before its message is
  archived `cancelled`, whatever its `ack`. Raising leaves the message claimed,
  so it is redelivered and the job runs again.
  """
  @callback on_cancel(Job.t(), reason :: term()) :: any()

  @doc """
  Called when the queue gives up on the job — its last attempt failed,
  crashed, timed out, or its task died before acking — right before the
  message is archived `discarded`, whatever its `ack`. For
  bookkeeping a run could not do itself (an extension settling state it
  keeps for the job). Raising leaves the message claimed, so it is
  redelivered and the discard tried again. Not called for a job that returns
  `{:cancel, reason}`: see `c:on_cancel/2`.
  """
  @callback on_discard(Job.t(), reason :: term()) :: any()

  @optional_callbacks backoff: 1, timeout: 1, on_cancel: 2, on_discard: 2

  @default_max_attempts 20

  @doc "The retry limit of a job whose worker (or message) states none."
  @spec default_max_attempts() :: pos_integer()
  def default_max_attempts, do: @default_max_attempts

  defmacro __using__(opts) do
    queue = Keyword.get(opts, :queue, :default)
    max_attempts = Keyword.get(opts, :max_attempts, @default_max_attempts)
    backoff = Keyword.get(opts, :backoff, [])
    timeout = Keyword.get(opts, :timeout, :infinity)
    ack = validate_ack!(Keyword.get(opts, :ack, :archive))
    unique = Keyword.get(opts, :unique)

    # A name written out is checked as the worker compiles; one given by an
    # expression only when `new/2` builds a job.
    if is_atom(queue) or is_binary(queue), do: Queues.validate_name!(queue)

    quote do
      @behaviour PgQueue.Worker

      # Checked and normalized once, as the worker compiles.
      @__unique__ PgQueue.Unique.normalize!(unquote(unique), unquote(ack))

      @doc false
      def __queue__, do: unquote(queue)

      @doc false
      def __max_attempts__, do: unquote(max_attempts)

      @doc """
      Builds an unsaved `PgQueue.Job` for this worker.

      ## Options
        * `:queue` - override the worker's default queue
        * `:max_attempts` - override the worker's default retry limit
        * `:metadata` - a map stored alongside the args
        * `:schedule_in` - seconds to delay before the job becomes runnable
        * `:ack` - override the worker's acknowledgement, `:archive` or
          `:delete` or `:ignore` (see "Acknowledgement" in `PgQueue.Worker`)
        * `:unique` - replace the worker's unique options, or turn them off
          with `false` (see `PgQueue.Unique`)
      """
      @spec new(map(), keyword()) :: PgQueue.Job.t()
      def new(args, opts \\ []) when is_map(args) do
        ack = PgQueue.Worker.validate_ack!(Keyword.get(opts, :ack, unquote(ack)))

        %PgQueue.Job{
          queue: PgQueue.Queues.validate_name!(Keyword.get(opts, :queue, unquote(queue))),
          worker: __MODULE__,
          args: args,
          max_attempts: Keyword.get(opts, :max_attempts, unquote(max_attempts)),
          metadata: PgQueue.Worker.fetch_metadata!(opts),
          schedule_in: Keyword.get(opts, :schedule_in),
          ack: ack,
          unique: PgQueue.Unique.__resolve__(Keyword.fetch(opts, :unique), @__unique__, ack)
        }
      end

      @impl PgQueue.Worker
      def backoff(%PgQueue.Job{attempt: attempt}) do
        PgQueue.Worker.backoff_seconds(attempt, unquote(backoff))
      end

      @impl PgQueue.Worker
      def timeout(%PgQueue.Job{}), do: unquote(timeout)

      defoverridable backoff: 1, timeout: 1
    end
  end

  @doc false
  @spec validate_ack!(term()) :: PgQueue.Job.ack()
  def validate_ack!(ack) when ack in [:archive, :delete, :ignore], do: ack

  def validate_ack!(ack) do
    raise ArgumentError,
          "PgQueue: :ack must be :archive, :delete or :ignore, got: #{inspect(ack)}"
  end

  # `new/2` ignores options it doesn't know, so a call still passing the option
  # under its former name, `:meta`, would lose its map without a word.
  @doc false
  @spec fetch_metadata!(keyword()) :: map()
  def fetch_metadata!(opts) do
    if Keyword.has_key?(opts, :meta) do
      raise ArgumentError, "PgQueue: the :meta option is now :metadata"
    end

    Keyword.get(opts, :metadata, %{})
  end

  @doc """
  Exponential backoff with optional jitter for `attempt` (1-based): `initial`
  seconds, times `factor` per further attempt, capped at `max`, plus up to
  `initial` random seconds with `jitter`. See "Retries and timeouts".
  """
  @spec backoff_seconds(pos_integer() | nil, keyword()) :: non_neg_integer()
  def backoff_seconds(attempt, opts \\ []) do
    initial = Keyword.get(opts, :initial, 5)
    factor = Keyword.get(opts, :factor, 2)
    cap = Keyword.get(opts, :max, 300)
    delay = min(trunc(initial * :math.pow(factor, max(attempt || 1, 1) - 1)), cap)

    if Keyword.get(opts, :jitter, true) and initial > 0,
      do: delay + :rand.uniform(ceil(initial)),
      else: delay
  end
end

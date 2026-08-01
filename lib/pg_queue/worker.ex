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
    * `{:discard, reason}` — do not retry; archived as `discarded`
    * `{:error, reason}`, or the function raises/exits — retried with backoff until
      `max_attempts` is reached, then archived as `discarded`
    * `{:snooze, seconds}` — rescheduled `seconds` later without consuming an attempt

  `use` also defines `new/1,2`, which builds an unsaved `PgQueue.Job` to enqueue
  with `PgQueue.insert/1`.
  """

  alias PgQueue.Job

  @type result ::
          :ok
          | {:ok, term()}
          | {:cancel, term()}
          | {:discard, term()}
          | {:error, term()}
          | {:snooze, non_neg_integer()}

  @callback perform(Job.t()) :: result()

  defmacro __using__(opts) do
    queue = Keyword.get(opts, :queue, :default)
    max_attempts = Keyword.get(opts, :max_attempts, 20)

    quote do
      @behaviour PgQueue.Worker

      @doc false
      def __queue__, do: unquote(queue)

      @doc false
      def __max_attempts__, do: unquote(max_attempts)

      @doc """
      Builds an unsaved `PgQueue.Job` for this worker.

      ## Options
        * `:queue` - override the worker's default queue
        * `:max_attempts` - override the worker's default retry limit
        * `:meta` - a metadata map stored alongside the args
        * `:schedule_in` - seconds to delay before the job becomes runnable
      """
      @spec new(map(), keyword()) :: PgQueue.Job.t()
      def new(args, opts \\ []) when is_map(args) do
        %PgQueue.Job{
          queue: Keyword.get(opts, :queue, unquote(queue)),
          worker: __MODULE__,
          args: args,
          max_attempts: Keyword.get(opts, :max_attempts, unquote(max_attempts)),
          meta: Keyword.get(opts, :meta, %{}),
          schedule_in: Keyword.get(opts, :schedule_in)
        }
      end
    end
  end
end

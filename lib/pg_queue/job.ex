defmodule PgQueue.Job do
  @moduledoc """
  A unit of work for `PgQueue`, analogous to `Oban.Job`.

  It carries the target `worker`, its `args`, and the `queue`. Once a message has
  been claimed, `attempt` holds pgmq's `read_ct` (the current, 1-based try) and
  `max_attempts` bounds the retries before the job is discarded.

  `worker` is normally the worker module. When a claimed message's stored
  worker name no longer resolves to a known module (the worker was renamed or
  removed, or only a newer node has it), it stays the raw string and
  `PgQueue.run_job/1` fails the job with `{:error, {:unknown_worker, name}}`.
  """

  @enforce_keys [:queue, :worker, :args, :max_attempts]
  defstruct [
    :id,
    :queue,
    :worker,
    :args,
    :max_attempts,
    :attempt,
    :enqueued_at,
    :schedule_in,
    meta: %{}
  ]

  @type t :: %__MODULE__{
          id: integer() | nil,
          queue: atom(),
          worker: module() | String.t(),
          args: map(),
          max_attempts: pos_integer(),
          attempt: pos_integer() | nil,
          enqueued_at: DateTime.t() | nil,
          schedule_in: non_neg_integer() | nil,
          meta: map()
        }
end

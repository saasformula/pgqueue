defmodule PgQueue.Job do
  @moduledoc """
  A unit of work for `PgQueue`, analogous to `Oban.Job`.

  It carries the target `worker`, its `args`, and the `queue`. Once a message has
  been claimed, `attempt` holds pgmq's `read_ct` (the current, 1-based try) and
  `max_attempts` bounds the retries before the job is discarded.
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
          worker: module(),
          args: map(),
          max_attempts: pos_integer(),
          attempt: pos_integer() | nil,
          enqueued_at: DateTime.t() | nil,
          schedule_in: non_neg_integer() | nil,
          meta: map()
        }
end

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

  `metadata` is a map stored alongside the args, under `"meta"` in the message.

  `ack` is how the queue acknowledges the finished job: `:archive` (the
  default), `:delete` or `:ignore` — see "Acknowledgement" in
  `PgQueue.Worker`. It's assigned to `:invalid` when the dev sets an
  unknown value.

  `unique` holds the job's unique options (see `PgQueue.Unique`), `nil` for
  a job that has none. `conflict?` is `true` on the job `PgQueue.insert/2`
  returns when it did not insert it, because another job with its key
  counts: `id` is then that job's message.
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
    :unique,
    ack: :archive,
    metadata: %{},
    conflict?: false
  ]

  @type t :: %__MODULE__{
          id: integer() | nil,
          queue: atom() | String.t(),
          worker: module() | String.t(),
          args: map(),
          max_attempts: pos_integer(),
          attempt: pos_integer() | nil,
          enqueued_at: DateTime.t() | nil,
          schedule_in: non_neg_integer() | nil,
          unique: PgQueue.Unique.t() | nil,
          ack: ack(),
          metadata: map(),
          conflict?: boolean()
        }

  @type ack :: :archive | :delete | :ignore | :invalid
end

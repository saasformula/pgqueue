defmodule PgQueue.RuntimeQueues do
  @moduledoc false

  # The queues created at runtime, as one subtree that `PgQueue.child_specs/0`
  # starts when the config has a prefix entry: `PgQueue.QueueSupervisor`,
  # which holds one supervisor per queue, then `PgQueue.Discovery`, which
  # starts and stops them.
  #
  # `:rest_for_one`, because Discovery reads which queues run from that
  # supervisor's children. The supervisor cannot give up on its own (every
  # child is temporary), but should it go down all the same, Discovery
  # restarts after it and its first scan starts every queue again. (Killed
  # outright, it leaves its children to shut down on their own: a queue whose
  # old supervisor still holds its name when that scan runs waits for the
  # next one.)

  use Supervisor

  def start_link(discovery_opts) do
    Supervisor.start_link(__MODULE__, discovery_opts, name: __MODULE__)
  end

  @impl true
  def init(discovery_opts) do
    Supervisor.init(
      [
        {DynamicSupervisor, name: PgQueue.QueueSupervisor, strategy: :one_for_one},
        {PgQueue.Discovery, discovery_opts}
      ],
      strategy: :rest_for_one
    )
  end
end

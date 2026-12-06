defmodule PgQueue.RuntimeQueues do
  @moduledoc false

  # The supervision subtree for queues created at runtime, started by
  # `PgQueue.child_specs/0` when the config has a prefix entry. It has two
  # children, started in this order:
  #
  #   * `PgQueue.QueueSupervisor`, a DynamicSupervisor holding one supervisor
  #     per runtime queue, which runs that queue's producer;
  #   * `PgQueue.Discovery`, which starts and stops those per-queue
  #     supervisors as queues appear in and vanish from the database.
  #
  # QueueSupervisor should never go down: its children are temporary, so their
  # exits never count against its restart budget. If it does go down anyway,
  # it comes back empty, and `:rest_for_one` restarts Discovery right after it:
  # Discovery's first scan starts every queue again, instead of the queues
  # staying stopped until its next periodic scan.
  #
  # If QueueSupervisor is killed outright (`:kill`), its per-queue supervisors
  # shut down on their own, and one may still hold its queue's name when that
  # first scan runs. That queue fails to start, with a warning, and the next
  # scan starts it.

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

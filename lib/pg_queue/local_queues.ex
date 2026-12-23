defmodule PgQueue.LocalQueues do
  @moduledoc false

  # Runs this node's queues: the configured ones, those `PgQueue.start_queue/2`
  # started, and those an app creates and drops at runtime, which the config
  # cannot list ahead of time (one per workflow, tenant or integration) and a
  # prefix entry (`prefix: "wf_"`) picks. Each runs in isolation: a queue that
  # keeps failing stops alone, and is started again later.
  #
  # Its children, started in this order:
  #
  #   * `PgQueue.QueueSupervisor`, a DynamicSupervisor holding one supervisor
  #     per queue, which runs that queue's producer;
  #   * `PgQueue.QueueManager`, which starts and stops those per-queue
  #     supervisors, beginning with the configured queues;
  #   * with a prefix entry, `PgQueue.Discovery`, which tells the manager
  #     which runtime queues appeared in the database and which vanished.
  #
  # This supervisor owns the manager's table of which queues run here, so a
  # queue `PgQueue.stop_queue/2` stopped stays stopped whichever child crashes.
  #
  # QueueSupervisor should never go down: its children are temporary, so their
  # exits never count against its restart budget. If it does go down anyway,
  # it comes back empty, and `:rest_for_one` restarts the manager right after
  # it, which starts every queue again.
  #
  # If QueueSupervisor is killed outright (`:kill`), its per-queue supervisors
  # shut down on their own, and one may still hold its queue's name when the
  # manager restarts. That queue fails to start, with a warning, and the
  # manager's next check starts it.

  use Supervisor

  alias PgQueue.QueueManager

  def start_link(opts) do
    Supervisor.start_link(__MODULE__, opts, name: __MODULE__)
  end

  @impl true
  def init(opts) do
    QueueManager.create_table()

    discovery =
      if Keyword.fetch!(opts, :queues).prefixes != [], do: [{PgQueue.Discovery, opts}], else: []

    Supervisor.init(
      [
        {DynamicSupervisor, name: PgQueue.QueueSupervisor, strategy: :one_for_one},
        {QueueManager, opts}
      ] ++ discovery,
      strategy: :rest_for_one
    )
  end
end

defmodule PgQueue.Initializer do
  @moduledoc """
  One-shot supervision-tree step that provisions every configured pgmq queue at
  boot, so the enqueue path (`PgQueue.Pgmq.send/3`) never has to create a queue
  on demand. `PgQueue.child_specs/0` places it ahead of the producers and
  notifier that read those queues.

  It is a `GenServer` purely to slot into a child spec: `init/1` creates the
  queues and returns `:ignore`, so no process lingers, and because `init/1` runs
  synchronously every queue exists before any later child boots. Provisioning
  is idempotent (`pgmq.create` is a no-op on an existing queue), so re-running
  it on a supervisor restart is harmless.

  It also creates the `paused_queues` table when it is missing (see
  `PgQueue.pause_queue/1`), which every producer's claim reads: a host that
  upgraded pgqueue without re-running `PgQueue.Migration.install_pgmq/1`
  would otherwise have no queue claim anything. Given no queue it runs no
  query, so a node without one boots while the database is down; for prefix
  entries `PgQueue.Discovery` creates the table.
  """
  use GenServer

  require Logger

  alias PgQueue.Pgmq

  @doc """
  Starts the initializer. `opts` carries `:queues`, a list of queue names to
  create. Always returns `:ignore` — the process only exists to run `init/1`.
  """
  @spec start_link(keyword()) :: :ignore
  def start_link(opts \\ []) do
    GenServer.start_link(__MODULE__, opts)
  end

  @impl GenServer
  def init(opts) do
    queues = Keyword.get(opts, :queues, [])
    Enum.each(queues, &Pgmq.create/1)
    if queues != [], do: PgQueue.Pause.ensure_table(PgQueue.Config.repo())
    Logger.debug(fn -> "PgQueue.Initializer provisioned queues: #{inspect(queues)}" end)
    :ignore
  end
end

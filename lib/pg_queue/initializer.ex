defmodule PgQueue.Initializer do
  @moduledoc """
  One-shot supervision-tree step that provisions every configured pgmq queue at
  boot, so the enqueue path (`PgQueue.Pgmq.send/3`) never has to create a queue
  on demand. Placed first in `PgQueue.child_specs/0`, ahead of the producers and
  notifier that read those queues.

  It is a `GenServer` purely to slot into a child spec: `init/1` creates the
  queues and returns `:ignore`, so no process lingers — the supervisor treats the
  child as started, keeps no pid for it, and moves on to the next child. Because
  `init/1` runs synchronously before `:ignore` is returned, every queue exists by
  the time any later child (producer, notifier) boots.

  Provisioning is idempotent (`pgmq.create` is a no-op when the queue already
  exists), so a supervisor restart re-running the initializer is harmless.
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
    Logger.debug(fn -> "PgQueue.Initializer provisioned queues: #{inspect(queues)}" end)
    :ignore
  end
end

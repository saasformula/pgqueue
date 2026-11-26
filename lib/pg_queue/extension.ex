defmodule PgQueue.Extension do
  @moduledoc """
  Plugs a library built on the queue into it — the way
  [pgmq_workflow](https://github.com/saasformula/pgmq_workflow)'s workflow
  engine does — without the queue knowing about it. List extension modules in
  the config:

      config :pgqueue, PgQueue, extensions: [PgWorkflow.Extension]

  Every callback is optional:

    * `c:child_specs/1` — children `PgQueue.child_specs/0` starts after the
      queue's own registry and before the producers and the notifier (skipped
      in the `:inline` / `:manual` testing modes, like the producers);
    * `c:notify_channels/0` and `c:handle_notification/2` — channels
      `PgQueue.Notifier` LISTENs on (with `notify: true`), each notification
      handed to the extension; a raise is logged, never fatal;
    * `c:prune/1` — work `PgQueue.Pruner` runs on its schedule, given the
      configured `prune_max_age` (seconds); a raise is logged, never fatal.

  An extension's workers can also react to a job's final discard with
  `c:PgQueue.Worker.on_discard/2`.
  """

  @doc "Children to start under the host's supervision tree, given the queue config."
  @callback child_specs(config :: keyword()) :: [Supervisor.child_spec() | {module(), term()}]

  @doc "LISTEN channels whose notifications `c:handle_notification/2` receives."
  @callback notify_channels() :: [String.t()]

  @doc "A notification on one of `c:notify_channels/0`."
  @callback handle_notification(channel :: String.t(), payload :: String.t()) :: any()

  @doc "Prune what the extension keeps, older than `max_age` seconds. Returns rows removed."
  @callback prune(max_age :: non_neg_integer()) :: non_neg_integer()

  @optional_callbacks child_specs: 1, notify_channels: 0, handle_notification: 2, prune: 1

  @doc "The extension modules configured under `config :pgqueue, PgQueue, extensions: [...]`."
  @spec configured() :: [module()]
  def configured do
    :pgqueue
    |> Application.get_env(PgQueue, [])
    |> Keyword.get(:extensions, [])
  end

  @doc false
  @spec child_specs(keyword()) :: [Supervisor.child_spec() | {module(), term()}]
  def child_specs(config) do
    for extension <- Keyword.get(config, :extensions, []),
        exports?(extension, :child_specs, 1),
        spec <- extension.child_specs(config),
        do: spec
  end

  @doc false
  @spec exports?(module(), atom(), arity()) :: boolean()
  def exports?(extension, function, arity) do
    Code.ensure_loaded?(extension) and function_exported?(extension, function, arity)
  end
end

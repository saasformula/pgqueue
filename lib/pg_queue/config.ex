defmodule PgQueue.Config do
  @moduledoc """
  The one place pgqueue reads its configuration — `config :pgqueue, PgQueue, ...`,
  described under "Configuration" in `PgQueue` — and the one table of its
  defaults. Every setting but `:repo` has a default.
  """

  @defaults [
    queues: [],
    crontab: [],
    timezone: "Etc/UTC",
    extensions: [],
    notify: false,
    notify_throttle_ms: 250,
    poll_interval: 1_000,
    queue_scan_interval: 30_000,
    job_timeout: :infinity,
    heartbeat: nil,
    prune_max_age: 60 * 60 * 24 * 7,
    prune_interval: 60 * 60 * 1_000,
    db_worker_logs: true,
    prepared_statements: true,
    worker_logs_queue: :default,
    testing: nil
  ]

  @doc "Every setting: what the host configured, over the defaults."
  @spec all() :: keyword()
  def all, do: Keyword.merge(@defaults, env())

  @doc "One setting. Raises for a `:repo` the host has not configured."
  @spec fetch!(atom()) :: term()
  def fetch!(key), do: Keyword.fetch!(all(), key)

  @doc "The host's Ecto repo."
  @spec repo() :: module()
  def repo, do: fetch!(:repo)

  defp env, do: Application.get_env(:pgqueue, PgQueue, [])
end

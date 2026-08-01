defmodule PgQueue.TestRepo do
  @moduledoc """
  Test-only Ecto repo for pgqueue's own suite. pgqueue is a pure library — in
  production it talks to whatever repo the host configures — so the suite
  brings its own, pointed at the shared test database (see `config/test.exs`)
  and sandboxed by `PgQueue.QueueCase`.
  """
  use Ecto.Repo, otp_app: :pgqueue, adapter: Ecto.Adapters.Postgres
end

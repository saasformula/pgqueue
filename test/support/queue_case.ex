defmodule PgQueue.QueueCase do
  @moduledoc """
  Test case for pgqueue's DB-backed tests: sandboxes `PgQueue.TestRepo`, which
  `test_helper.exs` has already pointed pgqueue at (and installed pgmq plus the
  workflow tables on). Queue tables and workflow rows created inside a test
  roll back with the sandbox transaction.
  """
  use ExUnit.CaseTemplate

  using do
    quote do
      alias PgQueue.TestRepo
    end
  end

  setup tags do
    # A host app's suite may have claimed the memoized repo when both run in
    # one umbrella `mix test`. Claim it back rather than depend on run order.
    PgQueue.Testing.put_repo(PgQueue.TestRepo)

    pid = Ecto.Adapters.SQL.Sandbox.start_owner!(PgQueue.TestRepo, shared: not tags[:async])
    on_exit(fn -> Ecto.Adapters.SQL.Sandbox.stop_owner(pid) end)
    :ok
  end
end

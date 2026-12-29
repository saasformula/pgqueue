defmodule PgQueue.MigrationTest.UniqueIndexes do
  @moduledoc false
  use Ecto.Migration

  # Only so that it runs on the sandbox's one connection.
  @disable_ddl_transaction true
  @disable_migration_lock true

  def up, do: PgQueue.Migration.up_unique_indexes(queues: [:mig_missing, :mig_bare])
  def down, do: :ok
end

defmodule PgQueue.MigrationTest do
  @moduledoc """
  Covers `PgQueue.Migration` run as a migration in the sandbox.
  `scripts/real_unique_e2e.exs` covers a concurrent index build, which cannot
  run in the sandbox's transaction.
  """
  use PgQueue.QueueCase, async: false

  test "up_unique_indexes/1 skips a queue that does not exist yet" do
    TestRepo.query!("SELECT pgmq.create('mig_bare')")

    assert :ok = Ecto.Migrator.up(TestRepo, 1, PgQueue.MigrationTest.UniqueIndexes, log: false)

    assert TestRepo.query!(
             "SELECT indexname FROM pg_indexes WHERE schemaname = 'pgmq' " <>
               "AND indexname LIKE '%\\_mig\\_%unique_idx' ORDER BY indexname"
           ).rows == [["a_mig_bare_unique_idx"], ["q_mig_bare_unique_idx"]]

    refute PgQueue.Pgmq.exists?(:mig_missing)
  end
end

# Workflow workers shared by the workflow test files. They live in
# test/support (compiled for :test) rather than in one test file, so every
# test file can run on its own.

defmodule PgQueue.CompositionTest.WorkflowWorker do
  @moduledoc false
  use PgQueue.Workflow, queue: :composition_test

  @impl PgQueue.Workflow
  def process(job), do: PgQueue.CompositionTest.Runner.run(job)
end

defmodule PgQueue.CompositionTest.IgnoreWorker do
  @moduledoc false
  use PgQueue.Workflow,
    queue: :composition_test,
    on_cancelled: :ignore,
    on_discarded: :ignore

  @impl PgQueue.Workflow
  def process(job), do: PgQueue.CompositionTest.Runner.run(job)
end

defmodule PgQueue.CompositionTest.OtherQueueWorker do
  @moduledoc false
  use PgQueue.Workflow, queue: :composition_other

  @impl PgQueue.Workflow
  def process(job), do: PgQueue.CompositionTest.Runner.run(job)
end

defmodule PgQueue.CompositionTest.ChainRunner do
  @moduledoc """
  Shared `process/1` body for `PgQueue.Chain` test workers. Logs the job's
  `"label"` in execution order and, via `"outcome"`, can `cancel` to exercise
  the `on_cancelled` policy or `fail_first` to exercise retry ordering.
  """

  alias PgQueue.CompositionTest.Log

  @spec run(PgQueue.Job.t()) :: PgQueue.Worker.result()
  def run(%PgQueue.Job{args: args} = job) do
    Log.append(args["run_id"], args["label"])

    case args["outcome"] do
      "cancel" -> {:cancel, {:boom, args["label"]}}
      "error" -> {:error, {:boom, args["label"]}}
      "fail_first" when job.attempt == 1 -> {:error, {:boom, args["label"]}}
      _success -> :ok
    end
  end
end

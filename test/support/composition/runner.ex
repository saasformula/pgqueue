defmodule PgQueue.CompositionTest.Runner do
  @moduledoc """
  Shared `process/1` body for `PgQueue.Workflow` test workers.

  Behaviour is driven entirely by the job's args so a single implementation can
  play every role in a test DAG:

    * `"label"` — recorded in the execution `Log`.
    * `"outcome"` — `"cancel"` and `"error"` drive the failure/cascade paths;
      `"fail_first"` errors only on the job's first attempt, so retry paths can
      exercise a job that later succeeds; anything else succeeds. (`"error"`
      with `max_attempts: 1` yields a `discarded` job.)
    * `"value"` — echoed into the recorded output so dependents can read it.
    * `"update"` — returned as the `:update` directive (a shared-state write).
    * `"goto"` — returned as the `:goto` directive (the dependents to release).
    * `"send"` — child args (a list, or a map of name => args) sent as
      `WorkflowWorker` jobs in the same run (the `:send` directive).
    * `"read_state"` — when true, the shared state the job saw is recorded
      under `"state"`.

  A successful job records a map that also captures the names of the ancestors
  whose output it could see, which is what the cascading-context assertions
  inspect.
  """

  alias PgQueue.CompositionTest.Log
  alias PgQueue.Workflow

  @spec run(PgQueue.Job.t()) :: Workflow.result()
  def run(%PgQueue.Job{args: args} = job) do
    Log.append(args["run_id"], args["label"])

    case args["outcome"] do
      "cancel" ->
        {:cancel, {:boom, args["label"]}}

      "error" ->
        {:error, {:boom, args["label"]}}

      "fail_first" when job.attempt == 1 ->
        {:error, {:boom, args["label"]}}

      _success ->
        seen = Workflow.all_recorded(job, scope: :ancestors)

        value =
          %{"label" => args["label"], "value" => args["value"], "seen" => Map.keys(seen)}
          |> maybe_put_state(job, args["read_state"])

        case directives(args) do
          [] -> {:ok, value}
          directives -> {:ok, value, directives}
        end
    end
  end

  defp maybe_put_state(value, job, true), do: Map.put(value, "state", Workflow.get_state(job))
  defp maybe_put_state(value, _job, _no), do: value

  defp directives(args) do
    for {key, directive} <- [{"update", :update}, {"goto", :goto}, {"send", :send}],
        Map.has_key?(args, key) do
      {directive, directive_value(directive, args[key], args)}
    end
  end

  defp directive_value(:send, children, args) when is_list(children),
    do: Enum.map(children, &sent_job(&1, args))

  defp directive_value(:send, children, args) when is_map(children),
    do: Enum.map(children, fn {name, child} -> {name, sent_job(child, args)} end)

  defp directive_value(_directive, value, _args), do: value

  # A child's "max_attempts" key becomes the job option.
  defp sent_job(child, args) do
    opts = if child["max_attempts"], do: [max_attempts: child["max_attempts"]], else: []
    PgQueue.CompositionTest.WorkflowWorker.new(Map.put(child, "run_id", args["run_id"]), opts)
  end
end

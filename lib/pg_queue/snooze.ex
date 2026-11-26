defmodule PgQueue.Snooze do
  @moduledoc """
  Computes how long a gated job should snooze — used by `PgQueue.Chain`, and
  public for extensions that gate jobs the same way (pgmq_workflow's
  dependency gate).

  A gate returns `{:snooze, seconds}` until the job is ready.
  A fixed re-check interval would busy-poll: a job waiting on a dependency
  scheduled for tomorrow would wake thousands of times. `until_ready/2` instead
  snoozes until the earliest blocker could next change state:

    * a blocker that has never been claimed (`read_ct == 0`) cannot run before
      its visibility time — sleep until its `vt`;
    * a blocker that has been claimed (`read_ct > 0`) is either executing or in
      a retry backoff, and pgmq cannot tell those apart — it may finish any
      moment, so fall back to polling at the `floor`.

  Snoozing is attempt-neutral here by construction: `PgQueue.Pgmq.snooze/3`
  rolls back the `read_ct` bump the claim added, so — unlike Oban, where every
  snooze inflates `attempt` and therefore a later real failure's backoff — no
  backoff correction is needed.
  """

  @typedoc "The slice of a pgmq message the snooze math needs."
  @type blocker :: %{required(:vt) => DateTime.t(), required(:read_ct) => non_neg_integer()}

  @doc """
  Seconds to snooze so the job re-checks when the earliest of the `blockers`
  (pending pgmq messages) could next change state, but never sooner than `floor`.
  """
  @spec until_ready([blocker()], pos_integer()) :: pos_integer()
  def until_ready(blockers, floor) do
    blockers
    |> Enum.map(fn
      %{read_ct: 0, vt: %DateTime{} = vt} -> vt
      _claimed_or_unknown -> nil
    end)
    |> Enum.map(&diff_seconds/1)
    |> Enum.min(fn -> floor end)
    |> max(floor)
  end

  @doc """
  Seconds to snooze until `datetime`, but never sooner than `floor`. `nil` (no
  known time) falls back to `floor`.
  """
  @spec seconds_until(DateTime.t() | nil, pos_integer()) :: pos_integer()
  def seconds_until(datetime, floor) do
    datetime |> diff_seconds() |> max(floor)
  end

  defp diff_seconds(nil), do: 0
  defp diff_seconds(%DateTime{} = datetime), do: DateTime.diff(datetime, DateTime.utc_now())
end

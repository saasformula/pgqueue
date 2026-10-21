defmodule PgQueue.Workflow.Overwrite do
  @moduledoc """
  Marks a state-update value that bypasses its key's reducer — LangGraph's
  `Overwrite`. Build one with `PgQueue.Workflow.overwrite/1`.
  """

  @enforce_keys [:value]
  defstruct [:value]

  @type t :: %__MODULE__{value: term()}
end

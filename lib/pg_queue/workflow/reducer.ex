defmodule PgQueue.Workflow.Reducer do
  @moduledoc """
  Per-key reducers that fold a job's state update into a `PgQueue.Workflow`'s
  shared state — the counterpart of LangGraph's channel reducers.

  Each key of the state has one reducer, called as `reducer(current, update)`
  where `current` is the stored value (`nil` when the key is absent) and
  `update` the value a job returned for it:

    * `:replace` (default) — the update replaces the value (last writer wins).
    * `:append` — list concatenation; a non-list update is appended as one
      element.
    * `:merge` — shallow map merge, the update's keys win.
    * `:sum` — numeric addition, starting from `0`.
    * a custom reducer — any exported 2-arity function, given as `&Mod.fun/2`
      or `{Mod, :fun}`. It has to be a named function because the spec is
      persisted with the workflow and resolved again on whichever node settles
      the job.

  Wrapping an update value in `PgQueue.Workflow.overwrite/1` bypasses the
  key's reducer and stores the value as is (LangGraph's `Overwrite`) — the way
  to reset an `:append` list.

  State lives in a jsonb column, so updates are JSON-normalized (string keys,
  atoms as strings) before they are reduced: a reducer always sees values in
  the shape they are stored and read back in.
  """

  alias PgQueue.Workflow.Overwrite

  @builtins ~w(replace append merge sum)a

  @typedoc "A reducer as given to `PgQueue.Workflow.new/1`."
  @type spec ::
          :replace | :append | :merge | :sum | (term(), term() -> term()) | {module(), atom()}

  @doc """
  Validates reducer specs and converts them to their persisted (JSON) form:
  `%{"key" => "append" | %{"module" => ..., "function" => ...}}`. Accepts a map
  or keyword list keyed by state key. Raises `ArgumentError` on an unknown
  built-in or a function that cannot be persisted.
  """
  @spec persist(map() | keyword()) :: %{optional(String.t()) => term()}
  def persist(reducers) when is_map(reducers) or is_list(reducers) do
    Map.new(reducers, fn {key, spec} -> {to_key(key), persist_spec(key, spec)} end)
  end

  defp persist_spec(_key, spec) when spec in @builtins, do: Atom.to_string(spec)

  defp persist_spec(key, {module, function}) when is_atom(module) and is_atom(function) do
    unless Code.ensure_loaded?(module) and function_exported?(module, function, 2) do
      raise ArgumentError,
            "reducer for #{inspect(key)}: #{inspect(module)}.#{function}/2 is not an exported function"
    end

    %{"module" => Atom.to_string(module), "function" => Atom.to_string(function)}
  end

  defp persist_spec(key, fun) when is_function(fun, 2) do
    case Function.info(fun, :type) do
      {:type, :external} ->
        info = Function.info(fun)
        persist_spec(key, {info[:module], info[:name]})

      {:type, :local} ->
        raise ArgumentError,
              "reducer for #{inspect(key)} is an anonymous function, which cannot be " <>
                "persisted with the workflow — use a named one (&Module.fun/2)"
    end
  end

  defp persist_spec(key, spec) do
    raise ArgumentError,
          "unknown reducer for #{inspect(key)}: #{inspect(spec)} " <>
            "(expected one of #{inspect(@builtins)}, &Module.fun/2 or {Module, :fun})"
  end

  @doc """
  JSON-normalizes a state update, keeping `PgQueue.Workflow.overwrite/1`
  markers (with their values normalized) so `apply/3` can honor them. Raises
  when the update is not a map or a value is not JSON-encodable.
  """
  @spec normalize_update(map()) :: map()
  def normalize_update(update) when is_map(update) do
    Map.new(update, fn
      {key, %Overwrite{value: value}} -> {to_key(key), %Overwrite{value: json(value)}}
      {key, value} -> {to_key(key), json(value)}
    end)
  end

  def normalize_update(update) do
    raise ArgumentError, "a workflow state update must be a map, got: #{inspect(update)}"
  end

  @doc """
  Folds a normalized `update` into `state` with the persisted `reducers`.
  Returns the new state, JSON-normalized.
  """
  @spec apply(map(), map(), map()) :: map()
  def apply(state, update, reducers) do
    update
    |> Enum.reduce(state, fn
      {key, %Overwrite{value: value}}, acc ->
        Map.put(acc, key, value)

      {key, value}, acc ->
        Map.put(
          acc,
          key,
          reduce(Map.get(reducers, key, "replace"), key, Map.get(acc, key), value)
        )
    end)
    |> json()
  end

  defp reduce("replace", _key, _current, update), do: update

  defp reduce("append", _key, current, update) do
    List.wrap(current) ++ if(is_list(update), do: update, else: [update])
  end

  defp reduce("merge", _key, current, update) when is_map(update) do
    Map.merge(current || %{}, update)
  end

  defp reduce("sum", _key, current, update) when is_number(update) do
    (current || 0) + update
  end

  defp reduce(%{"module" => module, "function" => function}, _key, current, update) do
    Kernel.apply(String.to_existing_atom(module), String.to_existing_atom(function), [
      current,
      update
    ])
  end

  defp reduce(reducer, key, _current, update) do
    raise ArgumentError,
          "cannot apply the #{inspect(reducer)} reducer of #{inspect(key)} to #{inspect(update)}"
  end

  defp to_key(key) when is_atom(key), do: Atom.to_string(key)
  defp to_key(key) when is_binary(key), do: key

  defp json(value), do: value |> Jason.encode!() |> Jason.decode!()
end

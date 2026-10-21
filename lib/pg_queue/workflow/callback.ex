defmodule PgQueue.Workflow.Callback do
  @moduledoc false

  # A user function persisted with a workflow (a reducer, a router) and called
  # again on whichever node settles a job. Only named, exported functions can
  # make that trip, so they are stored as `%{"module" => .., "function" => ..}`
  # and resolved back to existing atoms.

  @doc """
  Validates `fun` — `&Mod.fun/arity` or `{Mod, :fun}` — and returns its
  persisted form. `label` names the option in error messages.
  """
  @spec persist(term(), arity(), String.t()) :: %{String.t() => String.t()}
  def persist({module, function}, arity, label) when is_atom(module) and is_atom(function) do
    unless Code.ensure_loaded?(module) and function_exported?(module, function, arity) do
      raise ArgumentError,
            "#{label}: #{inspect(module)}.#{function}/#{arity} is not an exported function"
    end

    %{"module" => Atom.to_string(module), "function" => Atom.to_string(function)}
  end

  def persist(fun, arity, label) when is_function(fun, arity) do
    case Function.info(fun, :type) do
      {:type, :external} ->
        info = Function.info(fun)
        persist({info[:module], info[:name]}, arity, label)

      {:type, :local} ->
        raise ArgumentError,
              "#{label} is an anonymous function, which cannot be persisted with the " <>
                "workflow — use a named one (&Module.fun/#{arity})"
    end
  end

  def persist(other, arity, label) do
    raise ArgumentError,
          "#{label}: expected &Module.fun/#{arity} or {Module, :fun}, got: #{inspect(other)}"
  end

  @doc "Calls a persisted function with `args`."
  @spec call(map(), [term()]) :: term()
  def call(%{"module" => module, "function" => function}, args) do
    apply(String.to_existing_atom(module), String.to_existing_atom(function), args)
  end
end

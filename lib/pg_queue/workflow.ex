defmodule PgQueue.Workflow do
  @moduledoc """
  A workflow engine on top of `PgQueue` — compose jobs into a dependency graph,
  with pgmq as the execution transport and dedicated state tables as the source
  of truth. The pgmq-backed counterpart of Oban Pro's Workflow, with no Oban
  involved.

  A workflow is a set of named jobs wired together with `deps`. A job only runs
  once **all** of its dependencies have completed, which lets you express
  sequential (`a -> b -> c`), fan-out (`a -> [b, c]`) and fan-in
  (`[b, c] -> d`) topologies, plus nested sub-workflows. Dependencies that
  finish successfully can hand their return value down to dependents
  ("recorded" outputs / cascading context).

  ## Defining a workflow worker

      defmodule MyApp.Extract do
        use PgQueue.Workflow, queue: :automations, max_attempts: 3

        @impl PgQueue.Workflow
        def process(%PgQueue.Job{args: %{"url" => url}}) do
          {:ok, fetch(url)}
        end
      end

  A worker implements `c:process/1` instead of `c:PgQueue.Worker.perform/1`.
  The return value follows the same contract as `perform/1`
  (`:ok | {:ok, value} | {:error, term} | {:cancel, term} | {:snooze, seconds}`),
  and when it returns `{:ok, value}` the `value` is **recorded** so dependents
  can read it with `get_recorded/3`.

  ## Building and inserting

      alias PgQueue.Workflow

      Workflow.new()
      |> Workflow.add(:extract, MyApp.Extract.new(%{url: url}))
      |> Workflow.add(:transform, MyApp.Transform.new(%{}), deps: [:extract])
      |> Workflow.add(:load_a, MyApp.Load.new(%{sink: "a"}), deps: [:transform])
      |> Workflow.add(:load_b, MyApp.Load.new(%{sink: "b"}), deps: [:transform])
      |> Workflow.add(:notify, MyApp.Notify.new(%{}), deps: [:load_a, :load_b])
      |> Workflow.insert()

  `:extract` runs first; `:transform` waits for it; `:load_a`/`:load_b` fan out
  in parallel and `:notify` fans them back in. Jobs may target different queues;
  the graph spans them.

  `insert/2` writes the graph and enqueues all messages in one transaction on
  the configured repo — atomic, and it joins the caller's transaction when
  there is one. It bypasses the `:inline` testing mode on purpose: a workflow
  needs real queue state to gate on, so tests drive it with
  `PgQueue.drain_queue/2`.

  ## Reading upstream results

      def process(%PgQueue.Job{} = job) do
        token = PgQueue.Workflow.get_recorded(job, :extract)
        all = PgQueue.Workflow.all_recorded(job, scope: :ancestors)
        ...
      end

  ## Operating on a running workflow

      Workflow.status(workflow_id)
      #=> %{state: :running, counts: %{completed: 2, pending: 1}, ...}

      Workflow.cancel_all(workflow_id)    # stop everything still pending
      Workflow.retry_failed(workflow_id)  # resume after a failure

  `status/1` rolls the whole graph up into one state; `cancel_all/1` cancels
  every job that hasn't finished; `retry_failed/2` puts failed jobs — including
  the dependents a failure cascade-cancelled — back in line, optionally scoped
  to a subtree with `:names`. Each accepts the `%Workflow{}` struct, any member
  job, or the workflow id.

  ## How the engine works (and how it differs from Oban Pro)

  The graph lives in two tables installed by `PgQueue.Migration`
  (`pgqueue.workflows` and `pgqueue.workflow_jobs`): membership, edges, a
  per-job `remaining_deps` counter, terminal states and recorded outputs. The
  pgmq message carries only `workflow_id`/`name`; everything else is an indexed
  primary-key lookup, never a queue scan.

  Execution is **event-driven**, like Oban Pro's engine-level holds — not
  polling:

    * a job with dependencies is enqueued *suspended* (its pgmq visibility time
      is pushed `workflow_rescue_interval` out, so producers don't claim it);
    * when a job settles, the same transaction decrements each dependent's
      `remaining_deps`; whoever hits zero is woken (visibility now + a queue
      notify), so it starts immediately rather than on the next poll;
    * an upstream `cancelled`/`discarded` job settles its dependents as
      `cancelled` right there (the cascade), unless the dependent's
      `:on_cancelled`/`:on_discarded` policy is `:ignore` — in which case the
      failure counts as satisfied;
    * polling remains only as self-healing: if a suspended job is ever claimed
      anyway (rescue visibility elapsed, `drain_queue` in tests), its gate
      re-checks the tables and re-suspends — or short-circuits: a re-delivered
      message whose job already settled completes idempotently without running
      `process/1` again.

  Because the graph is not stored in pgmq messages, pruning the pgmq archive
  (`PgQueue.Pruner`) cannot break a running workflow or lose recorded outputs.
  Settled workflows are pruned from the state tables on the same `prune_max_age`
  schedule. One operational caveat remains: `retry_failed/2` rebuilds a job
  from its archived message, so a failed workflow should be retried within the
  prune window.

  Recorded values are `:erlang.term_to_binary/1`-encoded — keep them small.

  ## Uniqueness

  `insert(workflow, unique_key: key)` is enforced by a **unique index** on the
  workflows table — a hard guarantee, unlike a check-then-insert. Insertion is
  skipped (returning `[]`) while a workflow with the same key is running or
  completed; a failed/cancelled workflow releases its key to the next insert.

  ## Options

  Passed to `use PgQueue.Workflow` (`:queue` and `:max_attempts` are forwarded
  to `use PgQueue.Worker`):

    * `:wait` — floor, in seconds, for the gate's backstop snooze. Default `5`.
    * `:on_cancelled` — `:cancel` (default) cascades a cancelled dependency into
      this job; `:ignore` treats it as satisfied.
    * `:on_discarded` — `:cancel` (default) or `:ignore`, as above for discards.

  Engine configuration (`config :pgqueue, PgQueue, ...`):

    * `:workflow_rescue_interval` — seconds a dependency-gated job stays
      suspended before the polling backstop would claim it anyway. Default
      `#{300}`.
  """

  alias PgQueue.Job
  alias PgQueue.Pgmq
  alias PgQueue.Snooze

  @default_wait 5
  @default_rescue_interval 300

  @failed_states ~w(cancelled discarded)

  @typedoc "A dependency reference — the `name` given to another `add/4` call."
  @type dep :: atom() | String.t()

  @typedoc """
  Identifies an inserted workflow: the built `%Workflow{}` struct, any job
  belonging to it, or the workflow id itself.
  """
  @type target :: t() | Job.t() | String.t()

  @typedoc """
  A member job as the engine sees it: `:state` is `"pending"` while the job has
  not settled (suspended, runnable, executing and awaiting-retry are
  indistinguishable), or the terminal `"completed"` / `"cancelled"` /
  `"discarded"`. `:recorded` holds the decoded recorded value (or `nil`).
  """
  @type job_view :: %{
          name: String.t(),
          state: String.t(),
          queue: String.t(),
          worker: String.t(),
          deps: [String.t()],
          remaining_deps: non_neg_integer(),
          msg_id: integer() | nil,
          error: map() | nil,
          recorded: term(),
          inserted_at: DateTime.t(),
          settled_at: DateTime.t() | nil
        }

  @type t :: %__MODULE__{
          id: String.t(),
          nodes: [node_entry()],
          names: MapSet.t(String.t()),
          groups: %{optional(String.t()) => [String.t()]},
          context: map()
        }

  @typep node_entry :: %{name: String.t(), job: Job.t(), deps: [String.t()]}

  defstruct id: nil, nodes: [], names: MapSet.new(), groups: %{}, context: %{}

  @doc """
  Called instead of `c:PgQueue.Worker.perform/1`. Return `{:ok, value}` to
  record `value` for dependents.
  """
  @callback process(job :: Job.t()) :: PgQueue.Worker.result()

  # --- Worker macro -------------------------------------------------------

  @doc false
  defmacro __using__(opts) do
    {flow_opts, worker_opts} = Keyword.split(opts, [:wait, :on_cancelled, :on_discarded])

    quote location: :keep do
      use PgQueue.Worker, unquote(worker_opts)

      @behaviour PgQueue.Workflow

      @__workflow_opts__ unquote(flow_opts)

      # The builder reads the cascade policies off the worker module when
      # stamping graph rows, so the engine can cascade without loading code.
      @doc false
      def __workflow_opts__, do: @__workflow_opts__

      @impl PgQueue.Worker
      def perform(%PgQueue.Job{} = job) do
        PgQueue.Workflow.__perform__(__MODULE__, job, @__workflow_opts__)
      end
    end
  end

  # --- Builder ------------------------------------------------------------

  @doc """
  Start a new, empty workflow.

  ## Options

    * `:id` — override the generated workflow id (any string).
    * `:context` — a static map handed to every job, readable with `context/1`.
      JSON-normalized on insert (string keys).
  """
  @spec new(keyword()) :: t()
  def new(opts \\ []) do
    %__MODULE__{
      id: Keyword.get(opts, :id) || Ecto.UUID.generate(),
      context: Keyword.get(opts, :context, %{})
    }
  end

  @doc """
  Add a named job to the workflow.

  `job` is a `PgQueue.Job`, typically from a worker's `new/2`. Pass
  `deps: [names]` (or `deps: name`) to make it wait for other jobs. A name may
  reference a node added with `add/4` or a sub-workflow group added with
  `add_workflow/4`.
  """
  @spec add(t(), dep(), Job.t(), keyword()) :: t()
  def add(%__MODULE__{} = workflow, name, %Job{} = job, opts \\ []) do
    name = to_name(name)

    if MapSet.member?(workflow.names, name) or Map.has_key?(workflow.groups, name) do
      raise ArgumentError, "workflow already has a job named #{inspect(name)}"
    end

    node = %{name: name, job: job, deps: normalize_deps(opts[:deps])}

    %{workflow | nodes: [node | workflow.nodes], names: MapSet.put(workflow.names, name)}
  end

  @doc """
  Nest a whole sub-workflow under `name`.

  The sub-workflow's jobs are inlined with `name/subname` keys. Its root jobs
  (those with no internal deps) inherit `opts[:deps]`, and the group `name` can
  itself be used as a dependency — it expands to the sub-workflow's leaf jobs
  (those nothing else depends on). This lets a downstream job depend on "the
  whole sub-workflow finishing".

      inner =
        Workflow.new()
        |> Workflow.add(:fetch, Fetch.new(%{}))
        |> Workflow.add(:parse, Parse.new(%{}), deps: [:fetch])

      Workflow.new()
      |> Workflow.add(:setup, Setup.new(%{}))
      |> Workflow.add_workflow(:ingest, inner, deps: [:setup])
      |> Workflow.add(:report, Report.new(%{}), deps: [:ingest])
  """
  @spec add_workflow(t(), dep(), t(), keyword()) :: t()
  def add_workflow(%__MODULE__{} = workflow, name, %__MODULE__{} = sub, opts \\ []) do
    name = to_name(name)

    if MapSet.member?(workflow.names, name) or Map.has_key?(workflow.groups, name) do
      raise ArgumentError, "workflow already has a job or group named #{inspect(name)}"
    end

    parent_deps = normalize_deps(opts[:deps])
    namespace = fn sub_name -> name <> "/" <> sub_name end
    sub_nodes = ordered_nodes(sub)

    rewritten =
      Enum.map(sub_nodes, fn node ->
        deps =
          case node.deps do
            [] -> parent_deps
            deps -> Enum.map(deps, namespace)
          end

        %{node | name: namespace.(node.name), deps: deps}
      end)

    leaves = sub |> leaf_names() |> Enum.map(namespace)
    names = Enum.reduce(rewritten, workflow.names, &MapSet.put(&2, &1.name))

    # The sub-workflow's own groups come along too (namespaced), so a nested
    # sub-workflow that internally depends on one of its groups still resolves.
    sub_groups =
      Map.new(sub.groups, fn {group, group_leaves} ->
        {namespace.(group), Enum.map(group_leaves, namespace)}
      end)

    %{
      workflow
      | nodes: Enum.reverse(rewritten) ++ workflow.nodes,
        names: names,
        groups: workflow.groups |> Map.merge(sub_groups) |> Map.put(name, leaves),
        context: Map.merge(sub.context, workflow.context)
    }
  end

  @doc """
  Materialize the workflow into a list of `PgQueue.Job` structs, each stamped
  with the engine's message metadata (`workflow_id`/`name`, with args/meta
  JSON-normalized as enqueuing would). Validates the graph: unknown
  dependencies and cycles raise. Rarely needed directly — prefer `insert/2`.
  """
  @spec jobs(t()) :: [Job.t()]
  def jobs(%__MODULE__{} = workflow) do
    workflow |> materialize() |> Enum.map(& &1.job)
  end

  @doc """
  Insert the workflow — graph rows plus one pgmq message per job, atomically.
  Jobs without dependencies are immediately runnable (honoring `:schedule_in`);
  jobs with dependencies are enqueued suspended and woken by the engine as
  their dependencies settle. Returns the inserted jobs, or `[]` when
  `:unique_key` matched a workflow that is already running or completed.

  Deliberately ignores the `:inline` testing mode (see the module docs).

  ## Options

    * `:unique_key` — workflow-level idempotency key, enforced by a unique
      index (see the module docs).
  """
  @spec insert(t(), keyword()) :: [Job.t()]
  def insert(%__MODULE__{} = workflow, opts \\ []) do
    entries = materialize(workflow)
    unique_key = Keyword.get(opts, :unique_key)

    result =
      repo().transaction(fn ->
        if unique_key && skip_for_unique_key?(unique_key) do
          repo().rollback(:duplicate_workflow)
        else
          insert_workflow_row(workflow, unique_key)
          inserted = Enum.map(entries, &insert_entry(workflow.id, &1))

          entries
          |> Enum.filter(fn entry -> entry.deps == [] and (entry.job.schedule_in || 0) == 0 end)
          |> Enum.map(& &1.job.queue)
          |> Enum.uniq()
          |> Enum.each(&Pgmq.notify/1)

          inserted
        end
      end)

    case result do
      {:ok, inserted} -> inserted
      {:error, :duplicate_workflow} -> []
    end
  rescue
    # A concurrent insert with the same unique_key beat this one to the unique
    # index — the loser's transaction is void, which is exactly the guarantee.
    error in Postgrex.Error ->
      case error.postgres do
        %{code: :unique_violation, constraint: "workflows_unique_key_idx"} -> []
        _other -> reraise error, __STACKTRACE__
      end
  end

  # --- Reading results ----------------------------------------------------

  @doc """
  Return the member jobs of `job`'s workflow, settled and pending alike, as
  `t:job_view/0` maps.
  """
  @spec all_jobs(Job.t()) :: [job_view()]
  def all_jobs(%Job{} = job) do
    case Map.get(job.meta, "workflow_id") do
      nil -> []
      workflow_id -> fetch_views(workflow_id)
    end
  end

  @doc """
  Fetch the recorded return value of the dependency named `dep`.

  ## Options

    * `:default` — value to return when the dependency did not record anything
      (or does not exist). Default `nil`.
  """
  @spec get_recorded(Job.t(), dep(), keyword()) :: term()
  def get_recorded(%Job{} = job, dep, opts \\ []) do
    default = Keyword.get(opts, :default)

    with workflow_id when is_binary(workflow_id) <- Map.get(job.meta, "workflow_id"),
         %{rows: [[recorded]]} when is_binary(recorded) <-
           query!(
             "SELECT recorded FROM pgqueue.workflow_jobs WHERE workflow_id = $1 AND name = $2",
             [workflow_id, to_name(dep)]
           ) do
      decode(recorded)
    else
      _missing_or_unrecorded -> default
    end
  end

  @doc """
  Return a map of `name => recorded value` for upstream jobs that recorded one.

  ## Options

    * `:scope` — `:deps` (default) for direct dependencies, `:ancestors` for the
      full transitive upstream (cumulative/cascading context), or `:all` for
      every other job in the workflow.
  """
  @spec all_recorded(Job.t(), keyword()) :: %{optional(String.t()) => term()}
  def all_recorded(%Job{} = job, opts \\ []) do
    views = all_jobs(job)
    by_name = Map.new(views, fn view -> {view.name, view} end)
    self_name = Map.get(job.meta, "name")
    wanted = scoped_names(self_name, by_name, Keyword.get(opts, :scope, :deps))

    for name <- wanted,
        view = Map.get(by_name, name),
        not is_nil(view),
        not is_nil(view.recorded),
        into: %{} do
      {name, view.recorded}
    end
  end

  @doc """
  Read the static context given to `new(context: ...)` (JSON-normalized).
  """
  @spec context(Job.t()) :: map()
  def context(%Job{} = job) do
    with workflow_id when is_binary(workflow_id) <- Map.get(job.meta, "workflow_id"),
         %{rows: [[context]]} <-
           query!("SELECT context FROM pgqueue.workflows WHERE id = $1", [workflow_id]) do
      context
    else
      _missing -> %{}
    end
  end

  # --- Workflow-level operations -------------------------------------------

  @doc """
  Cancel every job in the workflow that has not settled, archiving each one's
  message as `cancelled`. Returns the number of jobs cancelled.

  A job that is executing right now cannot be interrupted, but its late outcome
  can no longer overwrite the cancellation — the settle guard and the archive's
  first-stamp-wins rule both hold — so the workflow settles as cancelled.
  """
  @spec cancel_all(target()) :: non_neg_integer()
  def cancel_all(target) do
    workflow_id = resolve_id(target)

    {:ok, count} =
      repo().transaction(fn ->
        %{rows: rows} =
          query!(
            "UPDATE pgqueue.workflow_jobs SET state = 'cancelled', error = $2::jsonb, " <>
              "settled_at = now() WHERE workflow_id = $1 AND state = 'pending' " <>
              "RETURNING queue, msg_id",
            [workflow_id, %{"reason" => "workflow cancelled"}]
          )

        Enum.each(rows, fn [queue, msg_id] ->
          Pgmq.archive(queue, msg_id, "cancelled", %{reason: "workflow cancelled"})
        end)

        length(rows)
      end)

    count
  end

  @doc """
  Put the workflow's failed jobs back in line so it resumes where it stopped.

  A failure usually takes a whole subtree with it: dependents of a `discarded`
  or `cancelled` job are settled `cancelled` by the cascade, and those states
  are final — re-running just the root would leave the rest stuck. This
  re-enqueues **every** failed job from its archived message (preserving the
  attempt count and raising `max_attempts` when it was exhausted), recomputes
  its `remaining_deps`, and suspends or wakes it accordingly — the engine then
  re-runs the subtree in graph order.

  Pass `:names` to scope the retry to one subtree: each named job plus every
  failed transitive dependent is retried, and other failed branches are left
  untouched.

  Returns the number of jobs retried. A job whose archived message was already
  pruned cannot be rebuilt and is skipped.

  ## Options

    * `:names` — job name(s) (e.g. `:extract` or `"ingest/fetch"`) whose failed
      subtree should be retried. Default: all failed jobs.
  """
  @spec retry_failed(target(), keyword()) :: non_neg_integer()
  def retry_failed(target, opts \\ []) do
    workflow_id = resolve_id(target)
    views = fetch_views(workflow_id)
    by_name = Map.new(views, fn view -> {view.name, view} end)
    failed = failed_views(views, opts[:names])
    retried_names = MapSet.new(failed, & &1.name)

    {:ok, count} =
      repo().transaction(fn ->
        Enum.count(failed, &retry_one(workflow_id, &1, by_name, retried_names))
      end)

    count
  end

  defp retry_one(workflow_id, view, by_name, retried_names) do
    remaining =
      Enum.count(view.deps, fn dep ->
        not dep_satisfied?(Map.get(by_name, dep), view, retried_names)
      end)

    with {:ok, payload} <- archived_payload(view),
         {:ok, new_msg_id} <- Pgmq.requeue_archived(view.queue, view.msg_id, payload) do
      query!(
        "UPDATE pgqueue.workflow_jobs SET state = 'pending', msg_id = $3, error = NULL, " <>
          "recorded = NULL, settled_at = NULL, remaining_deps = $4 " <>
          "WHERE workflow_id = $1 AND name = $2",
        [workflow_id, view.name, new_msg_id, remaining]
      )

      if remaining > 0 do
        Pgmq.set_vt(view.queue, new_msg_id, rescue_interval())
      else
        Pgmq.notify(view.queue)
      end

      true
    else
      _pruned_or_gone -> false
    end
  end

  # A dependency counts as satisfied for a retried job exactly as the live
  # cascade would treat it — completed, or failed-but-ignored by policy. A dep
  # that is itself being retried is pending again.
  defp dep_satisfied?(nil, _view, _retried), do: false

  defp dep_satisfied?(dep_view, view, retried_names) do
    cond do
      MapSet.member?(retried_names, dep_view.name) -> false
      dep_view.state == "completed" -> true
      dep_view.state == "cancelled" -> view.on_cancelled == "ignore"
      dep_view.state == "discarded" -> view.on_discarded == "ignore"
      true -> false
    end
  end

  # The archived pgmq message is the only place the job's args live; rebuild
  # the payload from it, bumping max_attempts past the spent attempts the way
  # Oban's retry does.
  defp archived_payload(view) do
    match = %{"meta" => %{"name" => view.name}}

    view.queue
    |> Pgmq.archived_matching(match)
    |> Enum.find(fn archived -> archived.msg_id == view.msg_id end)
    |> case do
      nil ->
        :error

      archived ->
        max_attempts = max(archived.message["max_attempts"] || 20, archived.read_ct + 1)
        {:ok, Map.put(archived.message, "max_attempts", max_attempts)}
    end
  end

  @doc """
  Roll the workflow's jobs up into a single status map, or `nil` when the
  workflow is unknown (never inserted — or already pruned).

      Workflow.status(workflow)
      #=> %{
      #     id: "9d5c…",
      #     state: :running,
      #     counts: %{completed: 2, pending: 1},
      #     nodes: %{"extract" => :completed, "transform" => :pending, ...}
      #   }

  Node states are `:pending` (not settled — suspended, runnable, executing and
  awaiting-retry are indistinguishable) or the terminal `:completed` /
  `:cancelled` / `:discarded`. The rolled-up `:state` is:

    * `:running` — at least one job may still execute.
    * `:completed` — every job completed.
    * `:failed` — every job settled and at least one was `discarded`.
    * `:cancelled` — every job settled, none discarded, some `cancelled`.
  """
  @spec status(target()) ::
          %{
            id: String.t(),
            state: :running | :completed | :failed | :cancelled,
            counts: %{optional(atom()) => pos_integer()},
            nodes: %{optional(String.t()) => atom()}
          }
          | nil
  def status(target) do
    workflow_id = resolve_id(target)

    case fetch_views(workflow_id) do
      [] ->
        nil

      views ->
        %{
          id: workflow_id,
          state: rollup_state(views),
          counts: Enum.frequencies_by(views, &state_atom/1),
          nodes: Map.new(views, fn view -> {view.name, state_atom(view)} end)
        }
    end
  end

  defp resolve_id(%__MODULE__{id: id}), do: id

  defp resolve_id(%Job{meta: %{"workflow_id" => id}}) when is_binary(id), do: id

  defp resolve_id(%Job{id: id}),
    do: raise(ArgumentError, "job #{inspect(id)} is not part of a workflow")

  defp resolve_id(id) when is_binary(id), do: id

  defp failed_views(views, nil), do: Enum.filter(views, &(&1.state in @failed_states))

  defp failed_views(views, names) do
    by_name = Map.new(views, fn view -> {view.name, view} end)
    roots = names |> List.wrap() |> Enum.map(&to_name/1)
    subtree = downstream(roots, dependents_index(views), MapSet.new())

    for name <- subtree,
        view = Map.get(by_name, name),
        not is_nil(view),
        view.state in @failed_states,
        do: view
  end

  # Reverse edges: name => the names that depend on it.
  defp dependents_index(views) do
    Enum.reduce(views, %{}, fn view, acc ->
      Enum.reduce(view.deps, acc, fn dep, deps_acc ->
        Map.update(deps_acc, dep, [view.name], &[view.name | &1])
      end)
    end)
  end

  defp downstream([], _index, seen), do: MapSet.to_list(seen)

  defp downstream([name | rest], index, seen) do
    if MapSet.member?(seen, name) do
      downstream(rest, index, seen)
    else
      downstream(Map.get(index, name, []) ++ rest, index, MapSet.put(seen, name))
    end
  end

  defp rollup_state(views) do
    states = Enum.map(views, & &1.state)

    cond do
      Enum.any?(states, &(&1 == "pending")) -> :running
      Enum.all?(states, &(&1 == "completed")) -> :completed
      "discarded" in states -> :failed
      true -> :cancelled
    end
  end

  defp state_atom(%{state: "pending"}), do: :pending
  defp state_atom(%{state: "completed"}), do: :completed
  defp state_atom(%{state: "cancelled"}), do: :cancelled
  defp state_atom(%{state: "discarded"}), do: :discarded

  # --- Runtime (invoked by the injected perform/1) ------------------------

  @doc false
  @spec __perform__(module(), Job.t(), keyword()) :: PgQueue.Worker.result()
  def __perform__(module, %Job{} = job, opts) do
    with workflow_id when is_binary(workflow_id) <- Map.get(job.meta, "workflow_id"),
         name when is_binary(name) <- Map.get(job.meta, "name") do
      gate(module, job, workflow_id, name, opts)
    else
      _not_a_workflow_job -> module.process(job)
    end
  end

  defp gate(module, job, workflow_id, name, opts) do
    case fetch_row(workflow_id, name) do
      # No graph state — the workflow was pruned away (or the message was
      # hand-crafted). Nothing can ever satisfy it; settle the message.
      nil ->
        {:cancel, {:missing_workflow, workflow_id}}

      # Re-delivered message for an already-settled job (crash after the
      # bookkeeping committed, or a cancel while executing): settle the message
      # to match without running the work again.
      %{state: "completed"} ->
        :ok

      %{state: state} when state in @failed_states ->
        {:cancel, {:workflow_state, state}}

      %{remaining_deps: 0} ->
        run(module, job, workflow_id, name)

      row ->
        {:snooze, backstop_snooze(workflow_id, row, opts)}
    end
  end

  defp run(module, job, workflow_id, name) do
    outcome =
      try do
        module.process(job)
      rescue
        error ->
          settle_crash_if_final(job, workflow_id, name, error)
          reraise error, __STACKTRACE__
      catch
        kind, reason ->
          settle_crash_if_final(job, workflow_id, name, {kind, reason})
          :erlang.raise(kind, reason, __STACKTRACE__)
      end

    settle_outcome(job, workflow_id, name, outcome)
    outcome
  end

  # Mirrors PgQueue.run_job/1's outcome mapping so the graph settles exactly
  # when the queue does: terminal outcomes settle here, retryable ones only on
  # the final attempt (the queue will discard the message right after).
  defp settle_outcome(job, workflow_id, name, outcome) do
    case outcome do
      :ok ->
        settle_completed(workflow_id, name, nil)

      {:ok, value} ->
        settle_completed(workflow_id, name, value)

      {:cancel, reason} ->
        settle_failed(workflow_id, name, "cancelled", %{"reason" => describe(reason)})

      :discard ->
        settle_failed(workflow_id, name, "discarded", %{"reason" => "discarded"})

      {:discard, reason} ->
        settle_failed(workflow_id, name, "discarded", %{"reason" => describe(reason)})

      {:error, reason} ->
        if final_attempt?(job) do
          settle_failed(workflow_id, name, "discarded", %{"reason" => describe(reason)})
        end

      {:snooze, _seconds} ->
        :noop

      # PgQueue treats any other value as success (re-running a deterministic
      # non-error return could never change it).
      other ->
        settle_completed(workflow_id, name, other)
    end

    :ok
  end

  defp settle_crash_if_final(job, workflow_id, name, error) do
    if final_attempt?(job) do
      settle_failed(workflow_id, name, "discarded", %{"reason" => describe(error)})
    end
  end

  defp final_attempt?(%Job{attempt: attempt, max_attempts: max}),
    do: is_integer(attempt) and attempt >= max

  # --- Engine bookkeeping --------------------------------------------------

  defp settle_completed(workflow_id, name, value) do
    recorded = if is_nil(value), do: nil, else: encode(value)

    settle(workflow_id, name, "completed", fn ->
      query!(
        "UPDATE pgqueue.workflow_jobs SET state = 'completed', recorded = $3, " <>
          "settled_at = now() WHERE workflow_id = $1 AND name = $2 AND state = 'pending'",
        [workflow_id, name, recorded]
      )
    end)
  end

  defp settle_failed(workflow_id, name, status, error) do
    settle(workflow_id, name, status, fn ->
      query!(
        "UPDATE pgqueue.workflow_jobs SET state = $3, error = $4::jsonb, " <>
          "settled_at = now() WHERE workflow_id = $1 AND name = $2 AND state = 'pending'",
        [workflow_id, name, status, error]
      )
    end)
  end

  # Settling and its consequences (dependent decrements, wakes, cascades) are
  # one transaction. The state guard makes it first-settle-wins: a late outcome
  # after a cancel_all changes nothing.
  defp settle(workflow_id, name, status, update_fun) do
    {:ok, _} =
      repo().transaction(fn ->
        case update_fun.() do
          %{num_rows: 1} -> propagate(workflow_id, name, status)
          %{num_rows: 0} -> :already_settled
        end
      end)

    :ok
  end

  # Tell every pending dependent that `name` settled with `status`: satisfied
  # dependencies decrement `remaining_deps` (waking at zero); a failure the
  # dependent's policy does not ignore settles it cancelled and recurses.
  defp propagate(workflow_id, name, status) do
    %{rows: rows} =
      query!(
        "SELECT name, on_cancelled, on_discarded FROM pgqueue.workflow_jobs " <>
          "WHERE workflow_id = $1 AND state = 'pending' AND deps @> ARRAY[$2]::text[]",
        [workflow_id, name]
      )

    Enum.each(rows, fn [dependent, on_cancelled, on_discarded] ->
      if satisfies?(status, on_cancelled, on_discarded) do
        satisfy_dependency(workflow_id, dependent)
      else
        cascade_cancel(workflow_id, dependent, name, status)
      end
    end)
  end

  defp satisfies?("completed", _on_cancelled, _on_discarded), do: true
  defp satisfies?("cancelled", on_cancelled, _on_discarded), do: on_cancelled == "ignore"
  defp satisfies?("discarded", _on_cancelled, on_discarded), do: on_discarded == "ignore"

  defp satisfy_dependency(workflow_id, dependent) do
    %{rows: rows} =
      query!(
        "UPDATE pgqueue.workflow_jobs SET remaining_deps = remaining_deps - 1 " <>
          "WHERE workflow_id = $1 AND name = $2 AND state = 'pending' " <>
          "RETURNING remaining_deps, queue, msg_id, schedule_in, inserted_at",
        [workflow_id, dependent]
      )

    case rows do
      [[0, queue, msg_id, schedule_in, inserted_at]] ->
        wake(queue, msg_id, schedule_in, inserted_at)

      _still_waiting_or_settled ->
        :ok
    end
  end

  # The last dependency just settled: make the suspended message visible — now,
  # or once its own :schedule_in (counted from insertion) has elapsed — and
  # nudge the queue's producer so it starts immediately.
  defp wake(queue, msg_id, schedule_in, inserted_at) do
    elapsed = DateTime.diff(DateTime.utc_now(), inserted_at)
    delay = max((schedule_in || 0) - elapsed, 0)
    :ok = Pgmq.set_vt(queue, msg_id, delay)

    if delay == 0, do: Pgmq.notify(queue)

    :ok
  end

  defp cascade_cancel(workflow_id, dependent, upstream, upstream_status) do
    error = %{"upstream" => upstream, "upstream_state" => upstream_status}

    %{rows: rows} =
      query!(
        "UPDATE pgqueue.workflow_jobs SET state = 'cancelled', error = $3::jsonb, " <>
          "settled_at = now() WHERE workflow_id = $1 AND name = $2 AND state = 'pending' " <>
          "RETURNING queue, msg_id",
        [workflow_id, dependent, error]
      )

    case rows do
      [[queue, msg_id]] ->
        Pgmq.archive(queue, msg_id, "cancelled", %{
          reason: describe({:upstream_failed, upstream, upstream_status})
        })

        propagate(workflow_id, dependent, "cancelled")

      _already_settled ->
        :ok
    end
  end

  # Backstop for a claimed-but-still-blocked message (rescue visibility
  # elapsed, or a test drain woke it): snooze until the earliest pending
  # dependency could next change state, then re-check.
  defp backstop_snooze(workflow_id, row, opts) do
    wait = Keyword.get(opts, :wait, @default_wait)

    %{rows: dep_rows} =
      query!(
        "SELECT queue, msg_id FROM pgqueue.workflow_jobs " <>
          "WHERE workflow_id = $1 AND state = 'pending' AND name = ANY($2)",
        [workflow_id, row.deps]
      )

    dep_rows
    |> Enum.group_by(fn [queue, _msg_id] -> queue end, fn [_queue, msg_id] -> msg_id end)
    |> Enum.flat_map(fn {queue, msg_ids} -> queued_by_ids(queue, msg_ids) end)
    |> Snooze.until_ready(wait)
  end

  defp queued_by_ids(queue, msg_ids) do
    %{rows: rows} =
      query!(
        "SELECT vt, read_ct FROM pgmq.#{Pgmq.queue_table(queue)} WHERE msg_id = ANY($1)",
        [msg_ids]
      )

    Enum.map(rows, fn [vt, read_ct] -> %{vt: vt, read_ct: read_ct} end)
  end

  # --- Insertion internals -------------------------------------------------

  # Expands groups, validates the graph, and stamps each node's job. The
  # message meta carries only the graph coordinates; everything else lives in
  # the workflow tables.
  defp materialize(%__MODULE__{} = workflow) do
    nodes = ordered_nodes(workflow)
    expanded = Map.new(nodes, fn node -> {node.name, expand_deps(node.deps, workflow)} end)

    validate_acyclic!(expanded)

    Enum.map(nodes, fn node ->
      deps = Map.fetch!(expanded, node.name)
      meta = %{"workflow_id" => workflow.id, "name" => node.name}
      job = node.job

      stamped = %{
        job
        | args: json_normalize(job.args),
          meta: job.meta |> json_normalize() |> Map.merge(meta)
      }

      %{name: node.name, job: stamped, deps: deps, policies: policies(job.worker)}
    end)
  end

  defp policies(worker) do
    opts =
      if Code.ensure_loaded?(worker) and function_exported?(worker, :__workflow_opts__, 0) do
        worker.__workflow_opts__()
      else
        []
      end

    %{
      on_cancelled: policy_value(opts, :on_cancelled),
      on_discarded: policy_value(opts, :on_discarded)
    }
  end

  defp policy_value(opts, key) do
    case Keyword.get(opts, key, :cancel) do
      :ignore -> "ignore"
      _cancel -> "cancel"
    end
  end

  defp skip_for_unique_key?(unique_key) do
    case query!("SELECT id FROM pgqueue.workflows WHERE unique_key = $1", [unique_key]) do
      %{rows: []} ->
        false

      %{rows: [[existing_id]]} ->
        case status(existing_id) do
          # A failed/cancelled run releases its key to this insert.
          %{state: state} when state in [:failed, :cancelled] ->
            query!("UPDATE pgqueue.workflows SET unique_key = NULL WHERE id = $1", [existing_id])
            false

          # Running or completed — or an empty stub, which only an aborted
          # insert could leave and a transaction cannot: skip.
          _running_completed_or_unknown ->
            true
        end
    end
  end

  defp insert_workflow_row(workflow, unique_key) do
    query!(
      "INSERT INTO pgqueue.workflows (id, unique_key, context) VALUES ($1, $2, $3::jsonb)",
      [workflow.id, unique_key, json_normalize(workflow.context)]
    )
  end

  defp insert_entry(workflow_id, entry) do
    job = entry.job
    delay = if entry.deps == [], do: job.schedule_in || 0, else: rescue_interval()

    # A unique FIFO group per job: ordering comes from the graph, and on a
    # `fifo: true` queue this keeps workflow jobs out of pgmq's shared default
    # group (which would serialize them with each other).
    {:ok, msg_id} =
      Pgmq.send(job.queue, PgQueue.encode(job),
        delay: delay,
        group: "workflow:#{workflow_id}:#{entry.name}"
      )

    query!(
      "INSERT INTO pgqueue.workflow_jobs (workflow_id, name, queue, worker, deps, " <>
        "remaining_deps, on_cancelled, on_discarded, schedule_in, msg_id) " <>
        "VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)",
      [
        workflow_id,
        entry.name,
        to_string(job.queue),
        to_string(job.worker),
        entry.deps,
        length(entry.deps),
        entry.policies.on_cancelled,
        entry.policies.on_discarded,
        job.schedule_in,
        msg_id
      ]
    )

    %{job | id: msg_id}
  end

  # --- Row access -----------------------------------------------------------

  # The SELECT list and the view fields, positionally — kept in one place so
  # they cannot drift.
  @row_fields ~w(name state queue worker deps remaining_deps on_cancelled
                 on_discarded schedule_in msg_id error recorded inserted_at settled_at)a
  @row_columns Enum.map_join(@row_fields, ", ", &Atom.to_string/1)

  defp fetch_row(workflow_id, name) do
    %{rows: rows} =
      query!(
        "SELECT #{@row_columns} FROM pgqueue.workflow_jobs WHERE workflow_id = $1 AND name = $2",
        [workflow_id, name]
      )

    case rows do
      [row] -> to_view(row)
      [] -> nil
    end
  end

  defp fetch_views(workflow_id) do
    %{rows: rows} =
      query!(
        "SELECT #{@row_columns} FROM pgqueue.workflow_jobs WHERE workflow_id = $1 " <>
          "ORDER BY inserted_at, name",
        [workflow_id]
      )

    Enum.map(rows, &to_view/1)
  end

  defp to_view(row) do
    view = @row_fields |> Enum.zip(row) |> Map.new()
    %{view | recorded: view.recorded && decode(view.recorded)}
  end

  # --- Dependency graph helpers ------------------------------------------

  defp expand_deps(deps, workflow) do
    expanded =
      deps
      |> Enum.flat_map(fn dep ->
        case Map.get(workflow.groups, dep) do
          nil -> [dep]
          leaves -> leaves
        end
      end)
      |> Enum.uniq()

    for dep <- expanded, not MapSet.member?(workflow.names, dep) do
      raise ArgumentError, "job depends on #{inspect(dep)}, which is not in the workflow"
    end

    expanded
  end

  # Kahn-style reachability: a cycle exists when some nodes can never have all
  # their dependencies resolved. Catches it at build time — a cyclic graph
  # would deadlock suspended at runtime.
  defp validate_acyclic!(graph) do
    resolved = resolve_nodes(graph, MapSet.new())

    if MapSet.size(resolved) != map_size(graph) do
      cycle =
        graph
        |> Map.keys()
        |> Enum.reject(&MapSet.member?(resolved, &1))
        |> Enum.sort()

      raise ArgumentError, "workflow has a dependency cycle among: #{inspect(cycle)}"
    end

    :ok
  end

  defp resolve_nodes(graph, resolved) do
    ready =
      for {name, deps} <- graph,
          not MapSet.member?(resolved, name),
          Enum.all?(deps, &MapSet.member?(resolved, &1)),
          do: name

    case ready do
      [] -> resolved
      _some -> resolve_nodes(graph, Enum.reduce(ready, resolved, &MapSet.put(&2, &1)))
    end
  end

  defp scoped_names(self_name, by_name, :deps) do
    case Map.get(by_name, self_name) do
      nil -> []
      view -> view.deps
    end
  end

  defp scoped_names(self_name, by_name, :all) do
    by_name
    |> Map.keys()
    |> Enum.reject(&(&1 == self_name))
  end

  defp scoped_names(self_name, by_name, :ancestors) do
    ancestors(scoped_names(self_name, by_name, :deps), by_name, MapSet.new())
  end

  defp ancestors([], _by_name, seen), do: MapSet.to_list(seen)

  defp ancestors([name | rest], by_name, seen) do
    if MapSet.member?(seen, name) do
      ancestors(rest, by_name, seen)
    else
      parent_deps =
        case Map.get(by_name, name) do
          nil -> []
          view -> view.deps
        end

      ancestors(parent_deps ++ rest, by_name, MapSet.put(seen, name))
    end
  end

  # A sub-workflow's leaves are the jobs nothing else depends on — with group
  # references expanded first, so depending on an inner group marks its members
  # as depended-upon.
  defp leaf_names(%__MODULE__{} = workflow) do
    nodes = ordered_nodes(workflow)

    depended_on =
      nodes
      |> Enum.flat_map(fn node ->
        Enum.flat_map(node.deps, &Map.get(workflow.groups, &1, [&1]))
      end)
      |> MapSet.new()

    nodes
    |> Enum.map(& &1.name)
    |> Enum.reject(&MapSet.member?(depended_on, &1))
  end

  defp ordered_nodes(%__MODULE__{nodes: nodes}), do: Enum.reverse(nodes)

  # --- Small utilities ----------------------------------------------------

  defp repo do
    :pgqueue
    |> Application.get_env(PgQueue, [])
    |> Keyword.fetch!(:repo)
  end

  defp query!(sql, params), do: repo().query!(sql, params)

  defp rescue_interval do
    :pgqueue
    |> Application.get_env(PgQueue, [])
    |> Keyword.get(:workflow_rescue_interval, @default_rescue_interval)
  end

  defp json_normalize(map) when is_map(map), do: Jason.decode!(Jason.encode!(map))

  defp normalize_deps(nil), do: []
  defp normalize_deps(deps) when is_list(deps), do: Enum.map(deps, &to_name/1)
  defp normalize_deps(dep), do: [to_name(dep)]

  defp to_name(name) when is_atom(name), do: Atom.to_string(name)
  defp to_name(name) when is_binary(name), do: name

  defp describe(reason) when is_binary(reason), do: reason
  defp describe(reason), do: inspect(reason)

  defp encode(term), do: term |> :erlang.term_to_binary() |> Base.encode64()

  defp decode(encoded) do
    encoded
    |> Base.decode64!()
    |> :erlang.binary_to_term([:safe])
  end
end

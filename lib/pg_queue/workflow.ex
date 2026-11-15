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
  can read it with `get_recorded/3`. A job may also return
  `{:ok, value, directives}` to act on the workflow as it completes — see
  "Shared state" below.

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

  ## Shared state

  Recorded outputs are per job. A workflow can also carry one shared **state**
  document that every job reads and writes — LangGraph's `StateGraph` state.
  Seed it with `new/1` and give each key a reducer that decides how writes
  combine (`PgQueue.Workflow.Reducer`: `:replace` by default, `:append`,
  `:merge`, `:sum`, or a named `&Mod.fun/2`):

      Workflow.new(
        state: %{"pages" => [], "words" => 0},
        reducers: [pages: :append, words: :sum]
      )

  A job writes by returning an `:update` directive:

      def process(%PgQueue.Job{args: %{"url" => url}}) do
        page = fetch(url)
        {:ok, page.id, update: %{pages: [page.id], words: page.word_count}}
      end

  and reads with `get_state/1`. `update_state/2` writes from outside the
  workflow (an operator, an API callback) with the same reducers, and
  `overwrite/1` bypasses a reducer for one write (e.g. to reset a list).

  An update is applied in the transaction that settles its job, under the
  workflow's row lock: concurrent branches never lose each other's writes, and
  an attempt that fails — or a job that settles any way other than completing —
  writes nothing. There are no LangGraph-style super-steps, so parallel
  branches see each other's writes in completion order: give keys that
  parallel branches write a commutative reducer (`:append`, `:sum`, `:merge`);
  `:replace` is last-writer-wins. State is stored as jsonb, so it is
  JSON-normalized (string keys) like `context/1`.

  ## Routing (conditional edges)

  By default a completed job releases all of its dependents. A job can instead
  choose which of them proceed — LangGraph's conditional edges — by returning
  a `:goto` directive:

      def process(%PgQueue.Job{} = job) do
        verdict = classify(job)
        {:ok, verdict, goto: if(verdict == "spam", do: :quarantine, else: :reply)}
      end

  or with a router declared on the graph, which keeps the decision out of the
  worker:

      Workflow.new()
      |> Workflow.add(:classify, Classify.new(%{}), route: &MyRoutes.after_classify/2)
      |> Workflow.add(:quarantine, Quarantine.new(%{}), deps: [:classify])
      |> Workflow.add(:reply, Reply.new(%{}), deps: [:classify])
      |> Workflow.add(:audit, Audit.new(%{}), deps: [:quarantine, :reply])

  A router is called as `router(value, state)` — the job's recorded value and
  the shared state after its own update — and, like `:goto`, names a
  dependent, a list of them, or `[]` for none. A sub-workflow's name selects
  its entry jobs, and names resolve relative to the routing job's own
  sub-workflow first, so a nested worker routes with its local names. An
  explicit `:goto` overrides the router. Naming the job itself or one of its
  ancestors loops back (see "Cycles"); naming anything else that is not one of
  its dependents fails the attempt like a crash.

  A dependent that is not chosen settles `skipped` without running, and the
  skip flows on: a job runs once all of its dependencies have settled **and at
  least one path reached it** — a dependency that completed and chose it (or
  did not route at all), or a failure its `:on_cancelled`/`:on_discarded`
  policy ignores. A job no path reached is skipped in turn. In the graph above,
  `audit` runs after whichever branch was taken. Skipped jobs count as
  successful when the workflow rolls up its status.

  ## Dynamic fan-out (send)

  The jobs added with `add/4` are known up front. A job can also fan out to
  jobs decided at runtime — LangGraph's `Send`, the map step of map-reduce —
  by returning a `:send` directive:

      defmodule MyApp.Plan do
        use PgQueue.Workflow

        @impl PgQueue.Workflow
        def process(%PgQueue.Job{args: %{"urls" => urls}}) do
          {:ok, length(urls), send: Enum.map(urls, &MyApp.Fetch.new(%{url: &1}))}
        end
      end

      Workflow.new(reducers: [pages: :append])
      |> Workflow.add(:plan, MyApp.Plan.new(%{urls: urls}))
      |> Workflow.add(:summarize, MyApp.Summarize.new(%{}), deps: [:plan])

  Each sent job joins the graph as a dependent of the sender, named
  `"sender/0"`, `"sender/1"`, … (or `"sender/name"` when sent as
  `{name, job}`), and runs as soon as the sender completes. Every dependent the
  sender released — all of them, or those it routed to — also waits for every
  sent job, so `summarize` runs once the whole fan-out has settled, however
  wide it turned out (LangGraph's deferred fan-in). Sent jobs are ordinary
  workflow jobs: they record values, write state (an `:append` reducer
  collects their results), route, and can send jobs of their own. They must be
  built from `PgQueue.Workflow` workers, may target any queue, and are inserted
  atomically with the sender's completion.

  ## Cycles

  The graph's `deps` must stay acyclic, but a job can route **back**: a
  `:goto` (or router result) naming the job itself or one of its ancestors
  loops the workflow — LangGraph's cyclic graphs. The classic agent loop:

      Workflow.new(state: %{messages: [prompt]}, reducers: [messages: :append])
      |> Workflow.add(:agent, Agent.new(%{}))
      |> Workflow.add(:tools, Tools.new(%{}), deps: [:agent])

  where `Agent` returns `goto: :tools` while the model asks for tools and
  `goto: []` once it answers, and `Tools` returns `goto: :agent`.

  Looping back re-runs the target and everything downstream of it as if for
  the first time — fresh messages, cleared recorded values and routing
  decisions, and the jobs a re-run sender had sent dropped (it sends again) —
  while the shared state carries on accumulating, which is what a loop is for.
  A run of the previous iteration still in flight (on a parallel branch) can
  never settle into the new one: its message is superseded, and the engine
  only acts on a job's current message.

  `new(recursion_limit: n)` bounds how many times a workflow may loop back
  (default `#{25}`) — LangGraph's `recursion_limit`, counted in loops rather
  than super-steps since a workflow's jobs mostly run in parallel. The
  loop-back that would exceed it fails its target as `discarded`, cascading
  like any failure; `retry_failed(workflow, recursion_limit: m)` raises the
  limit and resumes from there. `remaining_loops/1` lets a job wrap up before
  the limit (LangGraph's `RemainingSteps`). A job cannot route forward and loop
  back at once, nor send jobs while looping back.

  ## Human-in-the-loop

  A job can stop and wait for a person — LangGraph's `interrupt()`:

      def process(%PgQueue.Job{} = job) do
        draft = Workflow.get_recorded(job, :draft)
        verdict = Workflow.interrupt(%{question: "Publish this?", draft: draft})

        if verdict["approve"],
          do: {:ok, :approved, goto: :publish},
          else: {:ok, :rejected, goto: :revise}
      end

  The job pauses at `interrupt/1`: it stays pending, its message waits without
  spending attempts, the workflow reports `:interrupted`, and `interrupts/1`
  lists what each paused job asked. `resume/3` answers —
  `Workflow.resume(workflow, %{review: %{"approve" => true}})`, optionally with
  a state `update:` — and the job runs again from the start, `interrupt/1` now
  returning the answer. A job may interrupt several times; answers are matched
  in call order. Code before an interrupt runs again on resume, so keep it
  idempotent. Questions and answers are JSON.

  Static breakpoints pause without any code: `add(..., interrupt_before: true)`
  holds a job before it runs, and `interrupt_after: true` holds its completion
  before its dependents are released; `resume/3` lets either continue (the
  answer is ignored). Interrupts and breakpoints re-arm on every loop
  iteration (see "Cycles"), and `cancel_all/1` clears them.

  ## Time travel

  Every transaction that settles jobs or changes the state appends a
  **checkpoint** — LangGraph's checkpoints: its step number, what produced it
  (a job settling, `update_state/2`, an interrupt, a resume, a cancel, a retry,
  a replay), the state writes it applied, the jobs it settled (a failure and
  the cascade it causes are one step) and the state after it. `history/2`
  lists them newest first — LangGraph's `get_state_history` — and doubles as
  an audit trail of the run.

  `replay/3` travels back: `Workflow.replay(workflow, step)` restores the
  state as of `step` and runs every job that settled after it again, as if
  newly inserted, while jobs settled up to `step` keep their results
  (LangGraph's replay). With `update:` it forks instead: the update is applied
  on top of the restored state, so routers and jobs downstream decide afresh.
  The history is append-only — the original timeline stays, and the replay is
  a checkpoint of its own. Replayed jobs ask their interrupts again, loops get
  their loop count back, and jobs a replayed sender had sent are sent again.

  ## Streaming

  Every checkpoint is also an event in the workflow's event log, and a job can
  publish its own with `emit/2` — LangGraph's stream modes: a `:step` event
  carries what the step wrote and the state after it (`updates` and
  `values`), a `:custom` event whatever a job emitted (the stream writer).
  Read them with:

    * `events/2` — pull, after a cursor (the event id);
    * `stream/2` — a lazy stream that catches up, then follows the run live
      and ends once the workflow stops running (it completed, failed, was
      cancelled, or paused for a human) — LangGraph's `stream()`;
    * `await/2` — block until the workflow stops running, then get its
      `status/1` — LangGraph's `invoke()`;
    * `subscribe/1` — receive `{:pgqueue_workflow_event, id, event}` messages
      as events commit, e.g. in a LiveView. It needs `PgQueue.Notifier`
      (`notify: true`), which also makes `stream/2` and `await/2` wake on
      events instead of polling.

  ## Caching

  A worker can cache its results — LangGraph's `CachePolicy` —
  with `use PgQueue.Workflow, cache: [ttl: seconds]` (or `cache: true`, never
  expiring); `add(..., cache: false | true | [ttl: n])` overrides it per job.
  Before running, the job's input is hashed — its args and the workflow's
  shared state, or whatever its `c:cache_key/1` returns — and a live entry for
  that worker and key completes the job without running `process/1`,
  replaying the cached value, state writes and routing; the step is
  checkpointed with source `:cache`. Entries are shared by every workflow and
  pruned once expired; `clear_cache/1` drops them. Failures, results that send
  jobs, and runs that consumed `resume/3` answers are never cached.

  ## Error handling

  Retries are a worker's business — `max_attempts`, plus `backoff:` and
  `timeout:` (LangGraph's `RetryPolicy` and node timeouts, see
  `PgQueue.Worker`). Once a job's failure is final — its last attempt failed,
  crashed or timed out, or it discarded itself — its worker's optional
  `c:handle_error/2` gets a say, LangGraph's node error handler. Returning a
  completion settles the job `completed` instead, the error recorded with it,
  and its directives act as usual — typically routing to compensation
  (a saga):

      def process(job), do: with({:ok, id} <- charge(job), do: {:ok, id, goto: :ship})

      def handle_error(_job, reason),
        do: {:ok, nil, goto: :refund, update: %{failure: inspect(reason)}}

  Anything else lets the failure stand, cascading as usual. And should a final
  attempt never settle its graph itself — its run timed out or its task was
  killed — the queue settles it when it discards the message, so dependents
  never wait on a job that cannot run again.

  ## Visualization

  `to_mermaid/2` renders a workflow as a [Mermaid](https://mermaid.js.org)
  flowchart — LangGraph's `draw_mermaid()`: the graph as built (start/end,
  sub-workflows as subgraphs, a router's edges dotted, breakpoints dashed), or
  an inserted workflow as it stands (jobs colored by state, the routes taken
  thick, sent jobs hanging off their sender).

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
    * a job whose dependencies all settled without any path reaching it (see
      "Routing") is settled `skipped` in the same transaction, its suspended
      message archived, and the skip flows on to its own dependents;
    * polling remains only as self-healing: if a suspended job is ever claimed
      anyway (rescue visibility elapsed, `drain_queue` in tests), its gate
      re-checks the tables and re-suspends — or short-circuits: a re-delivered
      message whose job already settled completes idempotently without running
      `process/1` again.

  Because the graph is not stored in pgmq messages, pruning the pgmq archive
  (`PgQueue.Pruner`) cannot break a running workflow or lose recorded outputs.
  Each job's payload is stored with it too — its message is only a wake-up
  signal — so loops and `retry_failed/2` rebuild a job whatever became of its
  message, and the engine records which message is a job's current one: the
  gate and settles act only for that message. Settled workflows are pruned from
  the state tables on the same `prune_max_age` schedule.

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

  require Logger

  alias PgQueue.Job
  alias PgQueue.Pgmq
  alias PgQueue.Snooze
  alias PgQueue.Workflow.Callback
  alias PgQueue.Workflow.Mermaid
  alias PgQueue.Workflow.Overwrite
  alias PgQueue.Workflow.Reducer

  @default_wait 5
  @default_rescue_interval 300
  @default_recursion_limit 25

  # Every UPDATE settling a job stamps the step (checkpoint) of the
  # transaction settling it: the workflow's step is bumped once, at the end of
  # each checkpointing transaction (`checkpoint!/4`), under the workflow lock,
  # so `step + 1` is this transaction's step. `$1` is the workflow id.
  @settle_stamp "settled_at = now(), " <>
                  "settled_step = (SELECT w.step + 1 FROM pgqueue.workflows w WHERE w.id = $1)"

  # What can produce a checkpoint (history/2's `:source`).
  @checkpoint_sources Map.new(
                        ~w(input job cache update interrupt resume cancel retry replay)a,
                        &{Atom.to_string(&1), &1}
                      )

  # interrupt/1's view of the running job's resume answers, and the throw that
  # pauses it (see "Human-in-the-loop").
  @interrupt_key {__MODULE__, :interrupt}
  @interrupt_tag {__MODULE__, :interrupt}

  @failed_states ~w(cancelled discarded)

  # Settled without completing: a re-delivered message for one of these only
  # needs settling, never running.
  @inert_states ["skipped" | @failed_states]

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
  indistinguishable), or the terminal `"completed"` / `"skipped"` /
  `"cancelled"` / `"discarded"`. `:recorded` holds the decoded recorded value
  (or `nil`); `:routes` the dependents a completed job chose (`nil`: all).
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
          routes: [String.t()] | nil,
          sent_by: String.t() | nil,
          inserted_at: DateTime.t(),
          settled_at: DateTime.t() | nil
        }

  @type t :: %__MODULE__{
          id: String.t(),
          nodes: [node_entry()],
          names: MapSet.t(String.t()),
          groups: %{optional(String.t()) => [String.t()]},
          context: map(),
          state: map(),
          reducers: %{optional(String.t()) => term()},
          recursion_limit: pos_integer() | nil
        }

  @typep node_entry :: %{
           name: String.t(),
           job: Job.t(),
           deps: [String.t()],
           router: map() | nil,
           cache: :inherit | {:set, map() | nil},
           breakpoints: [String.t()]
         }

  @typedoc """
  What a job asks of the workflow as it completes, returned as
  `{:ok, value, directives}`:

    * `:update` — a map of state writes, folded in with each key's reducer.
    * `:goto` — the dependent(s) that proceed; the others are skipped (see
      "Routing"). `[]` releases none.
    * `:send` — jobs to add to the graph at runtime, as `[job | {name, job}]`
      (see "Dynamic fan-out").
  """
  @type directives :: [
          update: map(),
          goto: dep() | [dep()],
          send: [Job.t() | {dep(), Job.t()}]
        ]

  @typedoc "What `c:process/1` returns: a `t:PgQueue.Worker.result/0`, or a value with directives."
  @type result :: PgQueue.Worker.result() | {:ok, term(), directives()}

  defstruct id: nil,
            nodes: [],
            names: MapSet.new(),
            groups: %{},
            context: %{},
            state: %{},
            reducers: %{},
            recursion_limit: nil

  @doc """
  Called instead of `c:PgQueue.Worker.perform/1`. Return `{:ok, value}` to
  record `value` for dependents, or `{:ok, value, directives}` to also act on
  the workflow (see `t:directives/0`).
  """
  @callback process(job :: Job.t()) :: result()

  @doc """
  The input a cached job's result depends on (see "Caching"): two runs with
  equal keys share one cached result. Optional — the default is the job's
  args together with the workflow's shared state.
  """
  @callback cache_key(job :: Job.t()) :: term()

  @doc """
  Handle the job's final failure — LangGraph's node error handler (see
  "Error handling"). Called once retries are exhausted (or the job discarded
  itself), with the reason. Return `{:ok, value}` or `{:ok, value, directives}`
  to settle the job as completed instead — the failure handled, recorded with
  it — typically routing to a compensating job; anything else lets the failure
  stand. Optional.
  """
  @callback handle_error(job :: Job.t(), reason :: term()) :: result() | term()

  @optional_callbacks cache_key: 1, handle_error: 2

  # --- Worker macro -------------------------------------------------------

  @doc false
  defmacro __using__(opts) do
    {flow_opts, worker_opts} = Keyword.split(opts, [:wait, :on_cancelled, :on_discarded, :cache])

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
    * `:state` — the initial shared state (see "Shared state"). JSON-normalized
      on insert. Default `%{}`.
    * `:reducers` — a map or keyword list of state key => reducer (see
      `PgQueue.Workflow.Reducer`). Keys without one use `:replace`.
    * `:recursion_limit` — how many times jobs may loop back (see "Cycles").
      Default `#{@default_recursion_limit}`.
  """
  @spec new(keyword()) :: t()
  def new(opts \\ []) do
    %__MODULE__{
      id: Keyword.get(opts, :id) || Ecto.UUID.generate(),
      context: Keyword.get(opts, :context, %{}),
      state: Keyword.get(opts, :state, %{}),
      reducers: Reducer.persist(Keyword.get(opts, :reducers, %{})),
      recursion_limit: Keyword.get(opts, :recursion_limit)
    }
  end

  @doc """
  Add a named job to the workflow.

  `job` is a `PgQueue.Job`, typically from a worker's `new/2`. Pass
  `deps: [names]` (or `deps: name`) to make it wait for other jobs. A name may
  reference a node added with `add/4` or a sub-workflow group added with
  `add_workflow/4`.

  ## Options

    * `:deps` — the jobs (or sub-workflow groups) this one waits for.
    * `:route` — a router choosing which dependents proceed once this job
      completes, as `&Mod.fun/2` or `{Mod, :fun}` (see "Routing").
    * `:interrupt_before` — pause before the job runs, until `resume/3`
      (a static breakpoint, see "Human-in-the-loop").
    * `:interrupt_after` — pause once the job completes, before its
      dependents are released, until `resume/3`.
    * `:cache` — this job's cache policy, overriding its worker's: `false`,
      `true` or `[ttl: seconds]` (see "Caching").
  """
  @spec add(t(), dep(), Job.t(), keyword()) :: t()
  def add(%__MODULE__{} = workflow, name, %Job{} = job, opts \\ []) do
    name = to_name(name)

    if MapSet.member?(workflow.names, name) or Map.has_key?(workflow.groups, name) do
      raise ArgumentError, "workflow already has a job named #{inspect(name)}"
    end

    node = %{
      name: name,
      job: job,
      deps: normalize_deps(opts[:deps]),
      router: persist_router(opts[:route], name),
      cache:
        if(Keyword.has_key?(opts, :cache), do: {:set, cache_policy(opts[:cache])}, else: :inherit),
      breakpoints:
        for(
          {opt, point} <- [interrupt_before: "before", interrupt_after: "after"],
          opts[opt],
          do: point
        )
    }

    %{workflow | nodes: [node | workflow.nodes], names: MapSet.put(workflow.names, name)}
  end

  defp persist_router(nil, _name), do: nil
  defp persist_router(route, name), do: Callback.persist(route, 2, "router of #{inspect(name)}")

  @doc """
  Nest a whole sub-workflow under `name`.

  The sub-workflow's jobs are inlined with `name/subname` keys. Its root jobs
  (those with no internal deps) inherit `opts[:deps]`, and the group `name` can
  itself be used as a dependency — it expands to the sub-workflow's leaf jobs
  (those nothing else depends on). This lets a downstream job depend on "the
  whole sub-workflow finishing". The sub-workflow's context, initial state and
  reducers merge into the parent's, the parent winning on conflicting keys:
  there is one shared state per inserted workflow.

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
        context: Map.merge(sub.context, workflow.context),
        state: Map.merge(json_normalize(sub.state), json_normalize(workflow.state)),
        reducers: Map.merge(sub.reducers, workflow.reducers)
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
          initial_checkpoint!(workflow.id)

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

  # --- Streaming -------------------------------------------------------------

  @event_channel "pgqueue_workflow_events"

  @typedoc """
  One entry of a workflow's event stream (see "Streaming"), ordered by `:id`
  (the cursor for `events/2`):

    * `kind: :step` — a checkpoint was taken: the `t:checkpoint/0` fields
      (`:step`, `:source`, `:name`, `:writes`, `:settled`, `:state`) —
      LangGraph's `updates` and `values` stream modes in one;
    * `kind: :custom` — `:data` a job published with `emit/2` (its `:name`) —
      LangGraph's `custom` mode.
  """
  @type event :: %{
          required(:id) => pos_integer(),
          required(:kind) => :step | :custom,
          required(:inserted_at) => DateTime.t(),
          optional(atom()) => term()
        }

  @doc """
  The channel `PgQueue.Notifier` listens on for workflow events. Payloads are
  `"<event id>:<workflow id>"`.
  """
  @spec event_channel() :: String.t()
  def event_channel, do: @event_channel

  @doc """
  Publish a custom event to the workflow's stream — LangGraph's stream writer
  (`get_stream_writer()`): progress, partial results, anything a UI following
  the workflow wants to show. Call it from a job with the job (the event names
  it), or with any other target. `data` must be JSON; the event is written
  right away, outside the job's eventual settle, so it shows even if the job
  later fails.
  """
  @spec emit(target(), term()) :: :ok
  def emit(target, data) do
    name =
      case target do
        %Job{meta: %{"name" => name}} -> name
        _workflow -> nil
      end

    record_event!(resolve_id(target), "custom", name, json(data))
  end

  @doc """
  The workflow's events after the cursor `:after` (an event id, default `0`:
  from the start), oldest first, at most `:limit` (default 1000). The pull side
  of `stream/2` and `subscribe/1`.
  """
  @spec events(target(), keyword()) :: [event()]
  def events(target, opts \\ []) do
    %{rows: rows} =
      query!(
        """
        SELECT e.id, e.kind, e.inserted_at, e.name, e.data,
               c.step, c.source, c.name, c.writes, c.settled,
               (SELECT s.state FROM pgqueue.workflow_checkpoints s
                 WHERE s.workflow_id = e.workflow_id AND s.step <= e.step AND s.state IS NOT NULL
                 ORDER BY s.step DESC LIMIT 1)
          FROM pgqueue.workflow_events e
          LEFT JOIN pgqueue.workflow_checkpoints c
            ON c.workflow_id = e.workflow_id AND c.step = e.step
         WHERE e.workflow_id = $1 AND e.id > $2
         ORDER BY e.id
         LIMIT $3
        """,
        [resolve_id(target), Keyword.get(opts, :after, 0), Keyword.get(opts, :limit, 1000)]
      )

    Enum.map(rows, &to_event/1)
  end

  defp to_event([id, "step", at, _name, _data, step, source, name, writes, settled, state]) do
    %{
      id: id,
      kind: :step,
      inserted_at: at,
      step: step,
      source: Map.fetch!(@checkpoint_sources, source),
      name: name,
      writes: writes,
      settled: settled,
      state: state
    }
  end

  defp to_event([id, "custom", at, name, data | _checkpoint]) do
    %{id: id, kind: :custom, inserted_at: at, name: name, data: data}
  end

  @doc """
  A lazy stream of the workflow's events — LangGraph's `stream()`: it yields
  what already happened (after the `:after` cursor) and then follows the
  workflow live, ending once the workflow is no longer `:running` — it
  completed, failed, was cancelled, or paused for a human (`:interrupted`).

  New events are noticed by polling every `:poll` ms (default `100`) — or at
  once when `PgQueue.Notifier` is running (`notify: true`). `:timeout` (ms,
  default `:infinity`) ends the stream early.
  """
  @spec stream(target(), keyword()) :: Enumerable.t()
  def stream(target, opts \\ []) do
    workflow_id = resolve_id(target)
    poll = Keyword.get(opts, :poll, 100)

    Stream.resource(
      fn ->
        subscribed? = subscribe(workflow_id) == :ok

        {Keyword.get(opts, :after, 0), deadline(Keyword.get(opts, :timeout, :infinity)),
         subscribed?}
      end,
      fn
        :halt ->
          {:halt, :halt}

        {cursor, deadline, subscribed?} = acc ->
          # Running is observed before reading, so every event up to the
          # moment the workflow stopped is read before the stream ends.
          running? = running?(workflow_id)

          case events(workflow_id, after: cursor) do
            [] when not running? ->
              {:halt, acc}

            [] ->
              if expired?(deadline) do
                {:halt, acc}
              else
                await_event(workflow_id, wait_ms(deadline, poll))
                {[], acc}
              end

            events ->
              {events, {List.last(events).id, deadline, subscribed?}}
          end
      end,
      fn
        {_cursor, _deadline, true} -> unsubscribe(workflow_id)
        _acc -> :ok
      end
    )
  end

  @doc """
  Block until the workflow stops running — completes, fails, is cancelled or
  pauses for a human — and return its `status/1`: LangGraph's `invoke()`.
  `{:error, :timeout}` after `:timeout` ms (default `5000`; `:infinity`
  allowed). Polls every `:poll` ms (default `100`), or wakes at once on
  workflow events when `PgQueue.Notifier` is running.
  """
  @spec await(target(), keyword()) :: {:ok, map()} | {:error, :timeout | :not_found}
  def await(target, opts \\ []) do
    workflow_id = resolve_id(target)
    deadline = deadline(Keyword.get(opts, :timeout, 5_000))
    poll = Keyword.get(opts, :poll, 100)
    subscribed? = subscribe(workflow_id) == :ok

    try do
      await_loop(workflow_id, deadline, poll)
    after
      if subscribed?, do: unsubscribe(workflow_id)
    end
  end

  defp await_loop(workflow_id, deadline, poll) do
    case status(workflow_id) do
      nil ->
        {:error, :not_found}

      %{state: :running} ->
        if expired?(deadline) do
          {:error, :timeout}
        else
          await_event(workflow_id, wait_ms(deadline, poll))
          await_loop(workflow_id, deadline, poll)
        end

      status ->
        {:ok, status}
    end
  end

  @doc """
  Have the calling process receive the workflow's events as they are
  committed, as `{:pgqueue_workflow_event, workflow_id, event}` messages —
  for a LiveView or a channel following a run. Needs `PgQueue.Notifier`
  (`notify: true`); returns `{:error, :not_running}` otherwise, where
  `events/2` and `stream/2` still work by polling.
  """
  @spec subscribe(target()) :: :ok | {:error, :not_running}
  def subscribe(target) do
    if Process.whereis(PgQueue.WorkflowRegistry) do
      {:ok, _owner} = Registry.register(PgQueue.WorkflowRegistry, resolve_id(target), nil)
      :ok
    else
      {:error, :not_running}
    end
  end

  @doc "Stop receiving the workflow's events (see `subscribe/1`)."
  @spec unsubscribe(target()) :: :ok
  def unsubscribe(target) do
    if Process.whereis(PgQueue.WorkflowRegistry) do
      Registry.unregister(PgQueue.WorkflowRegistry, resolve_id(target))
    end

    :ok
  end

  @doc false
  # Called by PgQueue.Notifier for each workflow event notification: fetches
  # the event once and hands it to every subscriber of its workflow.
  @spec __dispatch_event__(String.t()) :: :ok
  def __dispatch_event__(payload) do
    with [id, workflow_id] <- String.split(payload, ":", parts: 2),
         {id, ""} <- Integer.parse(id),
         [_ | _] = subscribers <- Registry.lookup(PgQueue.WorkflowRegistry, workflow_id),
         [%{id: ^id} = event] <- events(workflow_id, after: id - 1, limit: 1) do
      Enum.each(subscribers, fn {pid, _value} ->
        send(pid, {:pgqueue_workflow_event, workflow_id, event})
      end)
    end

    :ok
  end

  # Appends to the event log and notifies listeners on commit.
  defp record_event!(workflow_id, kind, name, data) do
    query!(
      """
      WITH event AS (
        INSERT INTO pgqueue.workflow_events (workflow_id, kind, step, name, data)
        SELECT $1, $2, CASE WHEN $2 = 'step' THEN w.step END, $3, $4::jsonb
          FROM pgqueue.workflows w WHERE w.id = $1
        RETURNING id
      )
      SELECT pg_notify('#{@event_channel}', event.id || ':' || $1) FROM event
      """,
      [workflow_id, kind, name, data]
    )

    :ok
  end

  defp running?(workflow_id) do
    match?(%{state: :running}, status(workflow_id))
  end

  # Sleeps up to `ms`, waking early on a pushed event for this workflow.
  defp await_event(workflow_id, ms) do
    receive do
      {:pgqueue_workflow_event, ^workflow_id, _event} -> :ok
    after
      ms -> :ok
    end
  end

  defp deadline(:infinity), do: :infinity
  defp deadline(ms) when is_integer(ms), do: System.monotonic_time(:millisecond) + ms

  defp expired?(:infinity), do: false
  defp expired?(deadline), do: System.monotonic_time(:millisecond) >= deadline

  defp wait_ms(:infinity, poll), do: poll

  defp wait_ms(deadline, poll),
    do: max(min(poll, deadline - System.monotonic_time(:millisecond)), 0)

  # --- Shared state ---------------------------------------------------------

  @doc """
  Read the workflow's shared state (JSON-normalized), or `nil` when the
  workflow is unknown. From inside a job, pass the job.

  The read is not a snapshot of a "step": a parallel branch that completes
  while this job runs may have changed it by the time this job's own update
  lands — which its reducer accounts for.
  """
  @spec get_state(target()) :: map() | nil
  def get_state(target) do
    case query!("SELECT state FROM pgqueue.workflows WHERE id = $1", [resolve_id(target)]) do
      %{rows: [[state]]} -> state
      %{rows: []} -> nil
    end
  end

  @doc """
  Write to the workflow's shared state from outside its jobs — e.g. feeding a
  human decision or an operator's correction into a running workflow. The
  update goes through each key's reducer exactly as a job's `:update`
  directive does (wrap a value in `overwrite/1` to bypass it), under the same
  row lock. Returns the new state.
  """
  @spec update_state(target(), map()) :: {:ok, map()} | {:error, :not_found}
  def update_state(target, update) do
    workflow_id = resolve_id(target)
    update = Reducer.normalize_update(update)

    {:ok, result} =
      repo().transaction(fn ->
        case lock_workflow(workflow_id) do
          nil ->
            {:error, :not_found}

          row ->
            state = write_state(workflow_id, row, update)
            checkpoint!(workflow_id, "update", nil, update)
            {:ok, state}
        end
      end)

    result
  end

  @doc """
  Mark a state-update value that bypasses its key's reducer and is stored as
  is — LangGraph's `Overwrite`:

      {:ok, nil, update: %{pages: Workflow.overwrite([])}}
  """
  @spec overwrite(term()) :: Overwrite.t()
  def overwrite(value), do: %Overwrite{value: value}

  # --- Human-in-the-loop ----------------------------------------------------

  @doc """
  Pause the running job until a human (or any outside system) answers —
  LangGraph's `interrupt()`. Call it from `c:process/1`; `value` (JSON) is
  what `interrupts/1` shows the person answering.

  The first time, the job pauses here: it stays pending, its message waits
  without spending attempts, and the workflow reports `:interrupted`. Once
  `resume/3` answers it, the job runs again **from the start** and this call
  returns the answer instead. Several calls in one job are answered in call
  order, one resume each, so keep their order deterministic — and since code
  before an interrupt runs again on resume, keep it idempotent (or move it to
  an earlier job).
  """
  @spec interrupt(term()) :: term()
  def interrupt(value) do
    case Process.get(@interrupt_key) do
      {answers, index} ->
        Process.put(@interrupt_key, {answers, index + 1})

        case Enum.fetch(answers, index) do
          {:ok, answer} -> answer
          :error -> throw({@interrupt_tag, index, json(value)})
        end

      nil ->
        raise ArgumentError, "Workflow.interrupt/1 can only be called while a workflow job runs"
    end
  end

  @doc """
  Answer paused jobs and let them continue — LangGraph's
  `Command(resume: ...)`. `answers` maps each paused job's name to its answer
  (JSON-normalized; ignored for a breakpoint), so parallel interrupts can be
  resumed together:

      Workflow.resume(workflow, %{approve: %{"ok" => true}})

  A job paused in `interrupt/1` runs again and receives the answer; one held
  by a breakpoint continues (`interrupt_before:` runs it, `interrupt_after:`
  releases its dependents). All-or-nothing: if any named job is not paused,
  nothing is resumed.

  ## Options

    * `:update` — a state update applied in the same transaction, through the
      reducers (LangGraph's `Command(resume:, update:)`).
  """
  @spec resume(target(), map() | keyword(), keyword()) ::
          :ok | {:error, :not_found | {:not_interrupted, [String.t()]}}
  def resume(target, answers, opts \\ []) when is_map(answers) or is_list(answers) do
    workflow_id = resolve_id(target)
    answers = Map.new(answers, fn {name, answer} -> {to_name(name), json(answer)} end)
    update = opts[:update] && Reducer.normalize_update(opts[:update])

    {:ok, result} =
      repo().transaction(fn ->
        with workflow when not is_nil(workflow) <- lock_workflow(workflow_id),
             {:ok, paused} <- paused_jobs(workflow_id, Map.keys(answers)) do
          workflow =
            if update,
              do: %{workflow | state: write_state(workflow_id, workflow, update)},
              else: workflow

          Enum.each(paused, &continue(workflow_id, workflow, &1, answers[&1.name]))
          checkpoint!(workflow_id, "resume", nil, update)
          :ok
        else
          nil -> {:error, :not_found}
          {:error, _reason} = error -> error
        end
      end)

    result
  end

  @doc """
  The jobs waiting on `resume/3`, with what they are waiting for: `:interrupt`
  (a call to `interrupt/1`; `:value` is what it asked) or a `:before` /
  `:after` breakpoint.
  """
  @spec interrupts(target()) :: [
          %{name: String.t(), kind: :interrupt | :before | :after, value: term()}
        ]
  def interrupts(target) do
    %{rows: rows} =
      query!(
        "SELECT name, interrupt FROM pgqueue.workflow_jobs " <>
          "WHERE workflow_id = $1 AND interrupt IS NOT NULL ORDER BY inserted_at, name",
        [resolve_id(target)]
      )

    Enum.map(rows, fn
      [name, %{"breakpoint" => kind}] -> %{name: name, kind: String.to_atom(kind), value: nil}
      [name, %{"value" => value}] -> %{name: name, kind: :interrupt, value: value}
    end)
  end

  defp paused_jobs(workflow_id, names) do
    %{rows: rows} =
      query!(
        "SELECT name, interrupt, queue, msg_id, routes FROM pgqueue.workflow_jobs " <>
          "WHERE workflow_id = $1 AND name = ANY($2) AND interrupt IS NOT NULL",
        [workflow_id, names]
      )

    paused =
      Enum.map(rows, fn [name, interrupt, queue, msg_id, routes] ->
        %{name: name, interrupt: interrupt, queue: queue, msg_id: msg_id, routes: routes}
      end)

    case names -- Enum.map(paused, & &1.name) do
      [] -> {:ok, paused}
      not_paused -> {:error, {:not_interrupted, Enum.sort(not_paused)}}
    end
  end

  # One paused job continues: an interrupt/1 pause records its answer and runs
  # again, a before-breakpoint runs, an after-breakpoint releases what its
  # completion held back.
  defp continue(workflow_id, workflow, %{name: name} = paused, answer) do
    case paused.interrupt do
      %{"breakpoint" => "after"} = held ->
        query!(
          "UPDATE pgqueue.workflow_jobs SET interrupt = NULL WHERE workflow_id = $1 AND name = $2",
          [workflow_id, name]
        )

        case held do
          %{"loop" => targets} -> loop_back(workflow_id, workflow, targets)
          _release -> propagate(workflow_id, name, "completed", paused.routes)
        end

      %{"breakpoint" => "before"} ->
        query!(
          "UPDATE pgqueue.workflow_jobs SET interrupt = NULL, passed_before = true " <>
            "WHERE workflow_id = $1 AND name = $2",
          [workflow_id, name]
        )

        wake_now(paused.queue, paused.msg_id)

      %{"index" => _} ->
        query!(
          "UPDATE pgqueue.workflow_jobs SET interrupt = NULL, " <>
            "resumes = resumes || jsonb_build_array($3::jsonb) WHERE workflow_id = $1 AND name = $2",
          [workflow_id, name, answer]
        )

        wake_now(paused.queue, paused.msg_id)
    end
  end

  defp wake_now(queue, msg_id) do
    :ok = Pgmq.set_vt(queue, msg_id, 0)
    Pgmq.notify(queue)
  end

  # Folds `update` into the locked workflow row's state. Callers hold the row
  # lock (`lock_workflow/1`) in the current transaction.
  defp write_state(workflow_id, %{state: state, reducers: reducers}, update) do
    new_state = Reducer.apply(state, update, reducers)
    store_state(workflow_id, new_state)
    new_state
  end

  defp store_state(workflow_id, state) do
    query!("UPDATE pgqueue.workflows SET state = $2::jsonb WHERE id = $1", [workflow_id, state])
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
        lock_workflow(workflow_id)

        %{rows: rows} =
          query!(
            "UPDATE pgqueue.workflow_jobs SET state = 'cancelled', error = $2::jsonb, " <>
              "#{@settle_stamp} WHERE workflow_id = $1 AND state = 'pending' " <>
              "RETURNING queue, msg_id",
            [workflow_id, %{"reason" => "workflow cancelled"}]
          )

        Enum.each(rows, fn [queue, msg_id] ->
          Pgmq.archive(queue, msg_id, "cancelled", %{reason: "workflow cancelled"})
        end)

        # Nothing waits on a resume any more (an after-breakpoint holds a
        # completed job, which the cancel above left as it was).
        query!(
          "UPDATE pgqueue.workflow_jobs SET interrupt = NULL " <>
            "WHERE workflow_id = $1 AND interrupt IS NOT NULL",
          [workflow_id]
        )

        if rows != [], do: checkpoint!(workflow_id, "cancel", nil, nil)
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

  Returns the number of jobs retried. A job is rebuilt from its archived
  message when there is one (keeping its attempt count), else from the payload
  stored with it.

  ## Options

    * `:names` — job name(s) (e.g. `:extract` or `"ingest/fetch"`) whose failed
      subtree should be retried. Default: all failed jobs.
    * `:recursion_limit` — a new recursion limit for the workflow, e.g. to
      resume a loop that hit it (see "Cycles").
  """
  @spec retry_failed(target(), keyword()) :: non_neg_integer()
  def retry_failed(target, opts \\ []) do
    workflow_id = resolve_id(target)

    {:ok, count} =
      repo().transaction(fn ->
        # Read the graph under the lock, so no settle lands between deciding
        # what to retry and retrying it.
        lock_workflow(workflow_id)

        if limit = opts[:recursion_limit] do
          query!("UPDATE pgqueue.workflows SET recursion_limit = $2 WHERE id = $1", [
            workflow_id,
            limit
          ])
        end

        views = fetch_views(workflow_id)
        by_name = Map.new(views, fn view -> {view.name, view} end)
        failed = failed_views(views, opts[:names])
        retried_names = MapSet.new(failed, & &1.name)

        count = Enum.count(failed, &retry_one(workflow_id, &1, by_name, retried_names))
        if count > 0, do: checkpoint!(workflow_id, "retry", nil, nil)
        count
      end)

    count
  end

  defp retry_one(workflow_id, view, by_name, retried_names) do
    resolutions = Enum.map(view.deps, &dep_resolution(Map.get(by_name, &1), view, retried_names))
    remaining = Enum.count(resolutions, &(&1 == :pending))

    # The job was reached once already; once its retried dependencies settle,
    # whether it runs again depends on them (and any that released it).
    triggered = remaining == 0 or :release in resolutions

    with {:ok, new_msg_id} <- requeue(workflow_id, view) do
      query!(
        "UPDATE pgqueue.workflow_jobs SET state = 'pending', msg_id = $3, error = NULL, " <>
          "recorded = NULL, routes = NULL, settled_at = NULL, settled_step = NULL, " <>
          "remaining_deps = $4, triggered = $5 WHERE workflow_id = $1 AND name = $2",
        [workflow_id, view.name, new_msg_id, remaining, triggered]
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

  # Where a dependency stands for a retried job, exactly as the live engine
  # would see it: :pending (not settled — or being retried itself), :release
  # (completed and chose this job, or failed in a way its policy ignores), or
  # :pass (settled without choosing it).
  defp dep_resolution(nil, _view, _retried), do: :pending

  defp dep_resolution(dep_view, view, retried_names) do
    cond do
      MapSet.member?(retried_names, dep_view.name) ->
        :pending

      # Completed, but an after-breakpoint still holds its release.
      dep_view.state == "completed" and not is_nil(dep_view.interrupt) ->
        :pending

      dep_view.state == "completed" ->
        if routed_to?(dep_view, view.name), do: :release, else: :pass

      dep_view.state == "skipped" ->
        :pass

      dep_view.state == "cancelled" and view.on_cancelled == "ignore" ->
        :release

      dep_view.state == "discarded" and view.on_discarded == "ignore" ->
        :release

      true ->
        :pending
    end
  end

  defp routed_to?(%{routes: nil}, _name), do: true
  defp routed_to?(%{routes: routes}, name), do: name in routes

  # Prefer the archived message: requeuing it keeps the attempt count and FIFO
  # headers. Once pruned, the payload stored with the job rebuilds it afresh.
  defp requeue(workflow_id, view) do
    with :error <- requeue_archived(view) do
      case Map.get(stored_payloads(workflow_id, [view.name]), view.name) do
        payload when is_map(payload) ->
          send_message(workflow_id, view.name, view.queue, payload, 0)

        _no_payload ->
          :error
      end
    end
  end

  defp requeue_archived(view) do
    with {:ok, payload} <- archived_payload(view) do
      Pgmq.requeue_archived(view.queue, view.msg_id, payload)
    end
  end

  # Rebuilds the job's payload from its archived message, bumping max_attempts
  # past the spent attempts the way Oban's retry does.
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
  awaiting-retry are indistinguishable), `:interrupted` (paused until
  `resume/3`), or the terminal `:completed` / `:skipped` / `:cancelled` /
  `:discarded`. The rolled-up `:state` is:

    * `:interrupted` — at least one job waits on `resume/3` (see
      "Human-in-the-loop"); other branches may still be running.
    * `:running` — at least one job may still execute.
    * `:completed` — every job completed or was skipped (not routed to).
    * `:failed` — every job settled and at least one was `discarded`.
    * `:cancelled` — every job settled, none discarded, some `cancelled`.
  """
  @spec status(target()) ::
          %{
            id: String.t(),
            state: :interrupted | :running | :completed | :failed | :cancelled,
            step: non_neg_integer() | nil,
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
          step: current_step(workflow_id),
          counts: Enum.frequencies_by(views, &state_atom/1),
          nodes: Map.new(views, fn view -> {view.name, state_atom(view)} end)
        }
    end
  end

  @typedoc """
  One step of a workflow's history (`history/2`): its `:step` number, what
  produced it — `:input` (insertion), `:job` (a job settled, `:name`), `:update`
  (`update_state/2`), `:interrupt`, `:resume`, `:cancel`, `:retry`, `:replay`
  — the state `:writes` it applied, the jobs it `:settled` (name => state),
  and the `:state` after it.
  """
  @type checkpoint :: %{
          step: non_neg_integer(),
          source: atom(),
          name: String.t() | nil,
          writes: map() | nil,
          settled: %{optional(String.t()) => String.t()},
          state: map() | nil,
          inserted_at: DateTime.t()
        }

  @doc """
  The workflow's checkpoints, newest first — LangGraph's `get_state_history`
  (see "Time travel"). Pass `limit: n` for the latest `n`.
  """
  @spec history(target(), keyword()) :: [checkpoint()]
  def history(target, opts \\ []) do
    %{rows: rows} =
      query!(
        "SELECT step, source, name, writes, settled, state, inserted_at " <>
          "FROM pgqueue.workflow_checkpoints WHERE workflow_id = $1 ORDER BY step",
        [resolve_id(target)]
      )

    {checkpoints, _state} =
      Enum.map_reduce(rows, nil, fn [step, source, name, writes, settled, state, at], last ->
        state = state || last

        {%{
           step: step,
           source: Map.fetch!(@checkpoint_sources, source),
           name: name,
           writes: writes,
           settled: settled,
           state: state,
           inserted_at: at
         }, state}
      end)

    checkpoints = Enum.reverse(checkpoints)
    if limit = opts[:limit], do: Enum.take(checkpoints, limit), else: checkpoints
  end

  @doc """
  Time travel: resume the workflow from an earlier checkpoint `step` — LangGraph's
  replay, or a fork when given an `:update` (see "Time travel").

  The state goes back to what it was at `step` (then the update, if any, is
  applied through the reducers); every job that settled after `step` — and any
  still pending — runs again as if new, while jobs settled up to `step` keep
  their results. Returns `{:ok, jobs_to_run_again}`.

  ## Options

    * `:update` — a state update applied on top of the restored state.
  """
  @spec replay(target(), non_neg_integer(), keyword()) ::
          {:ok, non_neg_integer()} | {:error, :not_found | :unknown_step}
  def replay(target, step, opts \\ []) when is_integer(step) do
    workflow_id = resolve_id(target)
    update = opts[:update] && Reducer.normalize_update(opts[:update])

    {:ok, result} =
      repo().transaction(fn ->
        with workflow when not is_nil(workflow) <- lock_workflow(workflow_id),
             {:ok, snapshot} <- snapshot_at(workflow_id, step) do
          state =
            if update,
              do: Reducer.apply(snapshot.state, update, workflow.reducers),
              else: snapshot.state

          query!("UPDATE pgqueue.workflows SET state = $2::jsonb, loops = $3 WHERE id = $1", [
            workflow_id,
            state,
            snapshot.loops
          ])

          views = fetch_views(workflow_id)

          rewound =
            for view <- views,
                view.state == "pending" or (view.settled_step || -1) > step,
                into: MapSet.new(),
                do: view.name

          count = rewind(workflow_id, views, rewound, [], "the workflow was replayed")
          checkpoint!(workflow_id, "replay", nil, update)
          {:ok, count}
        else
          nil -> {:error, :not_found}
          :error -> {:error, :unknown_step}
        end
      end)

    result
  end

  # The state as of `step` (the latest snapshot at or before it) and the loop
  # count then.
  defp snapshot_at(workflow_id, step) do
    %{rows: rows} =
      query!(
        "SELECT c.loops, (SELECT s.state FROM pgqueue.workflow_checkpoints s " <>
          "WHERE s.workflow_id = $1 AND s.step <= $2 AND s.state IS NOT NULL " <>
          "ORDER BY s.step DESC LIMIT 1) " <>
          "FROM pgqueue.workflow_checkpoints c WHERE c.workflow_id = $1 AND c.step = $2",
        [workflow_id, step]
      )

    case rows do
      [[loops, state]] when is_map(state) -> {:ok, %{loops: loops, state: state}}
      _unknown_or_before_history -> :error
    end
  end

  @doc """
  How many more times the workflow may loop back before its recursion limit
  (see "Cycles") — LangGraph's `RemainingSteps`, for a job that would rather
  wrap up than fail. `nil` when the workflow is unknown.
  """
  @spec remaining_loops(target()) :: non_neg_integer() | nil
  def remaining_loops(target) do
    case query!("SELECT loops, recursion_limit FROM pgqueue.workflows WHERE id = $1", [
           resolve_id(target)
         ]) do
      %{rows: [[loops, limit]]} -> max((limit || @default_recursion_limit) - loops, 0)
      %{rows: []} -> nil
    end
  end

  @doc """
  Render the workflow as a [Mermaid](https://mermaid.js.org) flowchart —
  LangGraph's `draw_mermaid()` — to paste in a doc or a PR, or render in a
  dashboard.

  A built `%Workflow{}` renders its graph as defined: `start`/`end` nodes,
  sub-workflows as subgraphs, a router's edges dotted (conditional),
  breakpoints dashed. An inserted workflow — its id or any member job, or the
  struct with `live: true` — renders as it stands: each job colored by its
  state, the edges a routing job chose thick and the ones it passed over
  dotted, sent jobs hanging off their sender. Returns `nil` for an unknown
  workflow.
  """
  @spec to_mermaid(target(), keyword()) :: String.t() | nil
  def to_mermaid(target, opts \\ [])

  def to_mermaid(%__MODULE__{} = workflow, opts) do
    if Keyword.get(opts, :live, false),
      do: live_mermaid(workflow.id),
      else: static_mermaid(workflow)
  end

  def to_mermaid(target, _opts), do: live_mermaid(resolve_id(target))

  defp static_mermaid(workflow) do
    workflow
    |> ordered_nodes()
    |> Enum.map(fn node ->
      %{
        name: node.name,
        deps: expand_deps(node.deps, workflow),
        conditional: not is_nil(node.router),
        routes: nil,
        sent_by: nil,
        state: nil,
        breakpoints: node.breakpoints
      }
    end)
    |> Mermaid.render()
  end

  defp live_mermaid(workflow_id) do
    case fetch_views(workflow_id) do
      [] ->
        nil

      views ->
        %{rows: rows} =
          query!(
            "SELECT name FROM pgqueue.workflow_jobs WHERE workflow_id = $1 AND router IS NOT NULL",
            [workflow_id]
          )

        routers = MapSet.new(rows, fn [name] -> name end)

        views
        |> Enum.map(fn view ->
          %{
            name: view.name,
            deps: view.deps,
            conditional: MapSet.member?(routers, view.name),
            routes: view.routes,
            sent_by: view.sent_by,
            state: state_atom(view),
            breakpoints: view.breakpoints
          }
        end)
        |> Mermaid.render()
    end
  end

  defp current_step(workflow_id) do
    case query!("SELECT step FROM pgqueue.workflows WHERE id = $1", [workflow_id]) do
      %{rows: [[step]]} -> step
      %{rows: []} -> nil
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
      Enum.any?(views, &interrupted?/1) -> :interrupted
      Enum.any?(states, &(&1 == "pending")) -> :running
      Enum.all?(states, &(&1 in ["completed", "skipped"])) -> :completed
      "discarded" in states -> :failed
      true -> :cancelled
    end
  end

  defp interrupted?(view), do: not is_nil(view.interrupt)

  defp state_atom(%{interrupt: interrupt}) when not is_nil(interrupt), do: :interrupted
  defp state_atom(%{state: "pending"}), do: :pending
  defp state_atom(%{state: "completed"}), do: :completed
  defp state_atom(%{state: "skipped"}), do: :skipped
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
      # Directives have no workflow to act on; the queue sees a plain result.
      _not_a_workflow_job ->
        case module.process(job) do
          {:ok, value, directives} when is_list(directives) -> {:ok, value}
          outcome -> outcome
        end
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

      %{state: state} when state in @inert_states ->
        {:cancel, {:workflow_state, state}}

      # A message the job has moved past: a loop gave it a fresh one (see
      # "Cycles"). Only the current message may run the job.
      %{msg_id: current} when current != job.id ->
        {:cancel, {:superseded, current}}

      # Paused until resume/3 (see "Human-in-the-loop"): the rescue poll
      # claimed it anyway. Keep it waiting, without running it or spending an
      # attempt.
      %{interrupt: interrupt} when not is_nil(interrupt) ->
        {:snooze, rescue_interval()}

      %{remaining_deps: 0} = row ->
        if "before" in row.breakpoints and not row.passed_before do
          pause(workflow_id, name, job.id, %{"breakpoint" => "before"})
          {:snooze, rescue_interval()}
        else
          run(module, job, workflow_id, name, row)
        end

      row ->
        {:snooze, backstop_snooze(workflow_id, row, opts)}
    end
  end

  defp run(module, job, workflow_id, name, row) do
    # interrupt/1 answers from the job's resumes, in call order.
    Process.put(@interrupt_key, {row.resumes, 0})

    # Directives — and the cache key, user code too — are computed inside the
    # crash handling, so a malformed one fails the attempt like any other bug
    # in `process/1`.
    {outcome, directives, cache} =
      try do
        case cached(module, job, row) do
          {:hit, value, directives} ->
            {{:ok, value}, directives, :hit}

          put_or_nil ->
            {outcome, directives} = job |> module.process() |> split_directives()
            {outcome, directives, put_or_nil}
        end
      rescue
        error ->
          settle_crash_if_final(module, job, workflow_id, name, error)
          reraise error, __STACKTRACE__
      catch
        # interrupt/1 asked something no resume has answered yet: pause.
        :throw, {@interrupt_tag, index, value} ->
          {{:interrupt, index, value}, [], nil}

        kind, reason ->
          settle_crash_if_final(module, job, workflow_id, name, {kind, reason})
          :erlang.raise(kind, reason, __STACKTRACE__)
      after
        Process.delete(@interrupt_key)
      end

    try do
      settle_outcome(module, job, workflow_id, name, outcome, {directives, cache, nil})
    rescue
      # Settling itself failed (a reducer raised, the database blipped) and
      # rolled back: the job is still pending and the queue retries it. On the
      # final attempt the queue discards the message instead — settle the
      # graph to match, or dependents would wait on this job forever.
      error ->
        settle_crash_if_final(module, job, workflow_id, name, {:settle_failed, error})
        reraise error, __STACKTRACE__
    catch
      kind, reason ->
        settle_crash_if_final(module, job, workflow_id, name, {:settle_failed, {kind, reason}})
        :erlang.raise(kind, reason, __STACKTRACE__)
    end
  end

  # `{:ok, value, directives}` is the workflow-only result shape: the
  # directives are acted on while settling, and the queue sees `{:ok, value}`.
  defp split_directives({:ok, value, directives}) when is_list(directives) do
    {{:ok, value}, Enum.map(directives, &validate_directive/1)}
  end

  defp split_directives({:ok, _value, directives}) do
    raise ArgumentError,
          "workflow directives must be a keyword list, got: #{inspect(directives)}"
  end

  defp split_directives(outcome), do: {outcome, []}

  defp validate_directive({:update, update}), do: {:update, Reducer.normalize_update(update)}
  defp validate_directive({:goto, targets}), do: {:goto, normalize_targets(targets)}
  defp validate_directive({:send, jobs}) when is_list(jobs), do: {:send, normalize_sends(jobs)}

  defp validate_directive({:send, other}) do
    raise ArgumentError, "the :send directive takes a list of jobs, got: #{inspect(other)}"
  end

  defp validate_directive(other) do
    raise ArgumentError, "unknown workflow directive: #{inspect(other)}"
  end

  # Settles the graph for `outcome` and returns what the queue should see. A
  # pause leaves the job pending with its message snoozed (attempt-neutral)
  # until resume/3 wakes it.
  defp settle_outcome(_module, job, workflow_id, name, {:interrupt, index, value}, _completion) do
    pause(workflow_id, name, job.id, %{"index" => index, "value" => value})
    {:snooze, rescue_interval()}
  end

  defp settle_outcome(module, job, workflow_id, name, outcome, completion) do
    settle_result(module, job, workflow_id, name, outcome, completion)
    outcome
  end

  # Mirrors PgQueue.run_job/1's outcome mapping so the graph settles exactly
  # when the queue does: terminal outcomes settle here, retryable ones only on
  # the final attempt (the queue will discard the message right after).
  # Directives only ride on a completion.
  defp settle_result(module, job, workflow_id, name, outcome, completion) do
    case outcome do
      :ok ->
        settle_completed(workflow_id, name, job.id, nil, completion)

      {:ok, value} ->
        settle_completed(workflow_id, name, job.id, value, completion)

      {:cancel, reason} ->
        settle_failed(workflow_id, name, job.id, "cancelled", %{"reason" => describe(reason)})

      :discard ->
        settle_discarded(module, job, workflow_id, name, "discarded")

      {:discard, reason} ->
        settle_discarded(module, job, workflow_id, name, reason)

      {:error, reason} ->
        if final_attempt?(job), do: settle_discarded(module, job, workflow_id, name, reason)

      {:snooze, _seconds} ->
        :noop

      # PgQueue treats any other value as success (re-running a deterministic
      # non-error return could never change it).
      other ->
        settle_completed(workflow_id, name, job.id, other, completion)
    end

    :ok
  end

  defp settle_crash_if_final(module, job, workflow_id, name, error) do
    if final_attempt?(job), do: settle_discarded(module, job, workflow_id, name, error)
  end

  @doc false
  # PgQueue discarding a workflow job's message on its last attempt, for a
  # run that never settled the graph itself — killed by its timeout, or its
  # task died. Settles it (through handle_error/2) so dependents never wait on
  # a job that cannot run again; a job that already settled is left alone.
  @spec __discarded__(Job.t(), term()) :: :ok
  def __discarded__(%Job{meta: %{"workflow_id" => workflow_id, "name" => name}} = job, reason) do
    case fetch_row(workflow_id, name) do
      %{state: "pending", msg_id: msg_id} when msg_id == job.id ->
        settle_discarded(job.worker, job, workflow_id, name, reason)

      _settled_superseded_or_gone ->
        :ok
    end
  end

  def __discarded__(%Job{}, _reason), do: :ok

  # The job's failure is final. Its worker's handle_error/2 gets a say first:
  # returning a completion settles the job completed — the error handled and
  # recorded with it — acting on the directives it returned; anything else, or
  # a handler or handled settle that raises, settles it discarded.
  defp settle_discarded(module, job, workflow_id, name, reason) do
    error = %{"reason" => describe(reason)}

    with {:handled, value, directives} <- handle_error(module, job, reason),
         :ok <- settle_handled(workflow_id, name, job.id, value, {directives, nil, error}) do
      :ok
    else
      _unhandled -> settle_failed(workflow_id, name, job.id, "discarded", error)
    end
  end

  defp handle_error(module, job, reason) do
    if is_atom(module) and function_exported?(module, :handle_error, 2) do
      case job |> module.handle_error(reason) |> split_directives() do
        {:ok, directives} -> {:handled, nil, directives}
        {{:ok, value}, directives} -> {:handled, value, directives}
        _not_a_completion -> :unhandled
      end
    else
      :unhandled
    end
  rescue
    error ->
      Logger.error(
        "PgQueue.Workflow: #{inspect(module)}.handle_error/2 raised: " <> Exception.message(error)
      )

      :unhandled
  end

  defp settle_handled(workflow_id, name, msg_id, value, completion) do
    settle_completed(workflow_id, name, msg_id, value, completion)
  rescue
    error ->
      Logger.error(
        "PgQueue.Workflow: settling #{name}'s handled failure failed: " <>
          Exception.message(error)
      )

      :error
  end

  defp final_attempt?(%Job{attempt: attempt, max_attempts: max}),
    do: is_integer(attempt) and attempt >= max

  # --- Caching ---------------------------------------------------------------

  # Before running a job with a cache policy: `{:hit, value, directives}` for a
  # live cached result, else `{:put, worker, key, ttl}` to cache this run's. A resumed
  # job always runs — its answers are an input no key captures — and a job
  # without a policy is `nil`.
  defp cached(_module, _job, %{cache: nil}), do: nil
  defp cached(_module, _job, %{resumes: [_ | _]}), do: nil

  defp cached(module, %Job{} = job, %{cache: policy}) do
    key = cache_key(module, job)

    %{rows: rows} =
      query!(
        "SELECT result FROM pgqueue.workflow_cache WHERE worker = $1 AND key = $2 " <>
          "AND (expires_at IS NULL OR expires_at > now())",
        [to_string(module), key]
      )

    case rows do
      [[result]] ->
        {value, directives} = decode(result)
        {:hit, value, directives}

      [] ->
        {:put, to_string(module), key, policy["ttl"]}
    end
  end

  defp cache_key(module, job) do
    input =
      if function_exported?(module, :cache_key, 1),
        do: module.cache_key(job),
        else: {job.args, get_state(job)}

    :sha256
    |> :crypto.hash(:erlang.term_to_binary(input, [:deterministic]))
    |> Base.encode16(case: :lower)
  end

  # Stores a completion's result for later runs with the same key — not one
  # that sent jobs, which a cache hit could not send again.
  # A NULL ttl never expires.
  defp remember(value, directives, {:put, worker, key, ttl}) do
    unless Keyword.has_key?(directives, :send) do
      query!(
        "INSERT INTO pgqueue.workflow_cache (worker, key, result, expires_at) " <>
          "VALUES ($1, $2, $3, now() + make_interval(secs => $4::integer)) " <>
          "ON CONFLICT (worker, key) DO UPDATE SET result = EXCLUDED.result, " <>
          "inserted_at = now(), expires_at = EXCLUDED.expires_at",
        [worker, key, encode({value, directives}), ttl]
      )
    end

    :ok
  end

  defp remember(_value, _directives, _hit_or_uncached), do: :ok

  @doc """
  Drop cached job results (see "Caching"): every entry, or `worker`'s only.
  Returns how many were dropped.
  """
  @spec clear_cache(module() | :all) :: non_neg_integer()
  def clear_cache(worker \\ :all)

  def clear_cache(:all) do
    %{num_rows: count} = query!("DELETE FROM pgqueue.workflow_cache", [])
    count
  end

  def clear_cache(worker) when is_atom(worker) do
    %{num_rows: count} =
      query!("DELETE FROM pgqueue.workflow_cache WHERE worker = $1", [to_string(worker)])

    count
  end

  # --- Engine bookkeeping --------------------------------------------------

  defp settle_completed(workflow_id, name, msg_id, value, {directives, cache, error}) do
    settle(workflow_id, name, fn workflow ->
      %{rows: rows} =
        query!(
          "SELECT router, breakpoints FROM pgqueue.workflow_jobs " <>
            "WHERE workflow_id = $1 AND name = $2 AND state = 'pending' AND msg_id = $3",
          [workflow_id, name, msg_id]
        )

      case rows do
        # Only the current message's first completion acts: a late duplicate,
        # or a run a loop has superseded, must not write, route or send.
        [[router, breakpoints]] ->
          step =
            complete(
              workflow_id,
              workflow,
              name,
              {value, error},
              {router, breakpoints},
              directives
            )

          remember(value, directives, cache)
          if cache == :hit, do: put_elem(step, tuple_size(step) - 1, "cache"), else: step

        [] ->
          :already_settled
      end
    end)
  end

  # The winning completion. Its state update and routing decision are planned
  # first — a router sees the state this job leaves behind — then applied:
  # forward (releasing the dependents it chose and the jobs it sends), or back
  # to itself or an earlier job (a loop).
  defp complete(workflow_id, workflow, name, {value, error}, {router, breakpoints}, directives) do
    update = Keyword.get(directives, :update)

    state =
      if update,
        do: Reducer.apply(workflow.state, update, workflow.reducers),
        else: workflow.state

    targets =
      cond do
        Keyword.has_key?(directives, :goto) -> Keyword.fetch!(directives, :goto)
        router -> router |> Callback.call([value, state]) |> normalize_targets()
        true -> nil
      end

    plan = if targets, do: resolve_targets(workflow_id, name, targets), else: {:forward, nil}
    sends = Keyword.get(directives, :send, [])

    if match?({:back, _}, plan) and sends != [] do
      raise ArgumentError, "#{inspect(name)} cannot send jobs while looping back"
    end

    mark_completed(workflow_id, name, value, error)
    if update, do: store_state(workflow_id, state)

    after? = "after" in breakpoints

    case plan do
      {:forward, routes} ->
        sent = send_jobs(workflow_id, name, sends, routes)

        # Sent jobs are released whatever the routing chose.
        routes = routes && store_routes(workflow_id, name, routes ++ sent)

        # An after-breakpoint holds the release until resume/3.
        if after? do
          hold(workflow_id, name, %{"breakpoint" => "after"})
          {:done, update, "job"}
        else
          {:propagate, "completed", routes, update, "job"}
        end

      {:back, loop_targets} ->
        if after? do
          hold(workflow_id, name, %{"breakpoint" => "after", "loop" => loop_targets})
        else
          loop_back(workflow_id, workflow, loop_targets)
        end

        {:done, update, "job"}
    end
  end

  # Records why a job paused, under the workflow lock; its message stays
  # queued, snoozed by the caller, until resume/3 wakes it. Guarded like a
  # settle: a run a loop superseded, or a job cancelled meanwhile, records
  # nothing.
  defp pause(workflow_id, name, msg_id, interrupt) do
    {:ok, _} =
      repo().transaction(fn ->
        lock_workflow(workflow_id)

        %{num_rows: paused} =
          query!(
            "UPDATE pgqueue.workflow_jobs SET interrupt = $4::jsonb " <>
              "WHERE workflow_id = $1 AND name = $2 AND state = 'pending' AND msg_id = $3",
            [workflow_id, name, msg_id, interrupt]
          )

        if paused == 1, do: checkpoint!(workflow_id, "interrupt", name, nil)
      end)

    :ok
  end

  # A completed job holding its release (an after-breakpoint).
  defp hold(workflow_id, name, interrupt) do
    query!(
      "UPDATE pgqueue.workflow_jobs SET interrupt = $3::jsonb WHERE workflow_id = $1 AND name = $2",
      [workflow_id, name, interrupt]
    )
  end

  # `error` is set for a failure handle_error/2 handled.
  defp mark_completed(workflow_id, name, value, error) do
    recorded = if is_nil(value), do: nil, else: encode(value)

    query!(
      "UPDATE pgqueue.workflow_jobs SET state = 'completed', recorded = $3, " <>
        "error = $4::jsonb, #{@settle_stamp} WHERE workflow_id = $1 AND name = $2",
      [workflow_id, name, recorded, error]
    )
  end

  defp store_routes(workflow_id, name, routes) do
    query!(
      "UPDATE pgqueue.workflow_jobs SET routes = $3 WHERE workflow_id = $1 AND name = $2",
      [workflow_id, name, routes]
    )

    routes
  end

  # LangGraph's Send: each sent job joins the graph as a dependent of the
  # sender (suspended until the sender's completion releases it, in this same
  # transaction), and every dependent the sender released — `routes`, nil for
  # all — also waits for each sent job. Returns the new jobs' names.
  defp send_jobs(_workflow_id, _sender, [], _routes), do: []

  defp send_jobs(workflow_id, sender, sends, routes) do
    entries =
      Enum.map(sends, fn {child, job} ->
        %{
          name: sender <> "/" <> child,
          job: stamp(job, workflow_id, sender <> "/" <> child),
          deps: [sender],
          policies: policies(job.worker),
          router: nil,
          breakpoints: [],
          cache: policies(job.worker).cache,
          sent_by: sender
        }
      end)

    Enum.each(entries, &insert_entry(workflow_id, &1))
    names = Enum.map(entries, & &1.name)

    query!(
      "UPDATE pgqueue.workflow_jobs SET deps = deps || $3::text[], " <>
        "remaining_deps = remaining_deps + $4 " <>
        "WHERE workflow_id = $1 AND state = 'pending' AND deps @> ARRAY[$2]::text[] " <>
        "AND NOT (name = ANY($3)) AND ($5::text[] IS NULL OR name = ANY($5))",
      [workflow_id, sender, names, length(names), routes]
    )

    names
  end

  # A loop: `targets` (the routing job itself, or jobs upstream of it) and
  # everything downstream of them run again as if for the first time — with
  # the shared state as it stands now, which is what a loop accumulates. Every
  # rewound job gets a fresh message from its stored payload (an old one still
  # queued is archived as superseded), so a run of the previous iteration still
  # in flight can never settle into this one: settles and the gate are guarded
  # by message id. Jobs sent by a rewound job are dropped; its re-run sends
  # them again. Past the workflow's recursion limit the targets fail instead,
  # cascading like any failure.
  defp loop_back(workflow_id, workflow, targets) do
    views = fetch_views(workflow_id)
    rewound = targets |> downstream(dependents_index(views), MapSet.new()) |> MapSet.new()
    rewind(workflow_id, views, rewound, targets, "the workflow looped back")

    limit = workflow.recursion_limit || @default_recursion_limit

    if workflow.loops >= limit do
      error = %{"reason" => "recursion limit of #{limit} loops reached"}
      Enum.each(targets, &fail_pending(workflow_id, &1, "discarded", error))
    else
      query!("UPDATE pgqueue.workflows SET loops = loops + 1 WHERE id = $1", [workflow_id])
    end
  end

  # Puts the jobs in `rewound` (a set closed under "downstream of") back in
  # line as if newly inserted — used by loops and replays. Every one gets a
  # fresh message (a still-queued old one is archived as superseded, and the
  # message guards ignore an old run still in flight); jobs sent by a rewound
  # sender are dropped, since re-running the sender sends them again. Then,
  # with every counter recomputed, the jobs waiting on nothing either run (a
  # loop target, or one a settled dependency releases) or are skipped. Returns
  # how many jobs will run again.
  defp rewind(workflow_id, views, rewound, targets, why) do
    by_name = Map.new(views, fn view -> {view.name, view} end)
    {dropped, kept} = Enum.split_with(rewound, &MapSet.member?(rewound, by_name[&1].sent_by))
    payloads = stored_payloads(workflow_id, kept)

    Enum.each(rewound, fn name -> supersede(by_name[name], why) end)

    query!(
      "DELETE FROM pgqueue.workflow_jobs WHERE workflow_id = $1 AND name = ANY($2)",
      [workflow_id, dropped]
    )

    sets = {MapSet.new(kept), MapSet.new(dropped)}

    kept
    |> Enum.map(fn name ->
      reset_job(workflow_id, by_name[name], by_name, sets, name in targets, payloads[name])
    end)
    |> Enum.filter(&(&1.remaining == 0))
    |> Enum.each(fn
      %{triggered: true, queue: queue} -> Pgmq.notify(queue)
      job -> skip(workflow_id, job.name, job.queue, job.msg_id)
    end)

    length(kept)
  end

  # Resets one rewound job: pending, a fresh message, waiting on the
  # dependencies rewound with it. Reached (`triggered`) when it is a loop
  # target, a root, or a settled dependency releases it.
  defp reset_job(workflow_id, view, by_name, {kept, dropped}, target?, payload) do
    # Jobs sent by a rewound sender leave its dependents' deps; the re-run
    # sender appends its new sends again.
    deps = Enum.reject(view.deps, &MapSet.member?(dropped, &1))

    resolutions =
      Enum.map(deps, fn dep ->
        if MapSet.member?(kept, dep),
          do: :pending,
          else: dep_resolution(Map.get(by_name, dep), view, MapSet.new())
      end)

    remaining = Enum.count(resolutions, &(&1 == :pending))
    triggered = target? or deps == [] or :release in resolutions
    delay = if remaining > 0, do: rescue_interval(), else: 0

    {:ok, msg_id} =
      send_message(workflow_id, view.name, view.queue, payload || rebuild!(view), delay)

    query!(
      "UPDATE pgqueue.workflow_jobs SET state = 'pending', msg_id = $3, deps = $4, " <>
        "remaining_deps = $5, triggered = $6, error = NULL, recorded = NULL, routes = NULL, " <>
        "interrupt = NULL, resumes = '[]'::jsonb, passed_before = false, settled_at = NULL, " <>
        "settled_step = NULL WHERE workflow_id = $1 AND name = $2",
      [workflow_id, view.name, msg_id, deps, remaining, triggered]
    )

    %{
      name: view.name,
      queue: view.queue,
      msg_id: msg_id,
      remaining: remaining,
      triggered: triggered
    }
  end

  # Archives a still-queued message the engine is replacing, so no claimer runs
  # it; a settled job's message is already in the archive.
  defp supersede(%{state: "pending", queue: queue, msg_id: msg_id}, why) do
    Pgmq.archive(queue, msg_id, "cancelled", %{reason: "superseded: " <> why})
  end

  defp supersede(_settled, _why), do: false

  defp stored_payloads(workflow_id, names) do
    %{rows: rows} =
      query!(
        "SELECT name, payload FROM pgqueue.workflow_jobs WHERE workflow_id = $1 AND name = ANY($2)",
        [workflow_id, names]
      )

    Map.new(rows, fn [name, payload] -> {name, payload} end)
  end

  # Jobs inserted before payloads were stored: their current message, still
  # queued or archived, is the only copy.
  defp rebuild!(view) do
    match = %{"meta" => %{"name" => view.name}}
    current? = &(&1.msg_id == view.msg_id)

    found =
      Enum.find(Pgmq.queued_matching(view.queue, match), current?) ||
        Enum.find(Pgmq.archived_matching(view.queue, match), current?)

    case found do
      %{message: message} -> message
      nil -> raise ArgumentError, "cannot re-run #{inspect(view.name)}: its job payload is gone"
    end
  end

  defp send_message(workflow_id, name, queue, payload, delay) do
    # A unique FIFO group per job: ordering comes from the graph, and on a
    # `fifo: true` queue this keeps workflow jobs out of pgmq's shared default
    # group (which would serialize them with each other).
    Pgmq.send(queue, payload, delay: delay, group: "workflow:#{workflow_id}:#{name}")
  end

  defp settle_failed(workflow_id, name, msg_id, status, error) do
    settle(workflow_id, name, fn _workflow ->
      case query!(
             "UPDATE pgqueue.workflow_jobs SET state = $4, error = $5::jsonb, " <>
               "#{@settle_stamp} WHERE workflow_id = $1 AND name = $2 AND state = 'pending' " <>
               "AND msg_id = $3",
             [workflow_id, name, msg_id, status, error]
           ) do
        %{num_rows: 1} -> {:propagate, status, nil, nil, "job"}
        %{num_rows: 0} -> :already_settled
      end
    end)
  end

  # Settling and its consequences (state write, dependent decrements, wakes,
  # skips, cascades, loops) are one transaction, under the workflow's row lock.
  # The state and message guards make it first-settle-wins: a late outcome
  # after a cancel_all, or from a run a loop superseded, changes nothing.
  defp settle(workflow_id, name, settle_fun) do
    {:ok, _} =
      repo().transaction(fn ->
        workflow = lock_workflow(workflow_id)

        case settle_fun.(workflow) do
          {:propagate, status, routes, writes, source} ->
            propagate(workflow_id, name, status, routes)
            checkpoint!(workflow_id, source, name, writes)

          {:done, writes, source} ->
            checkpoint!(workflow_id, source, name, writes)

          :already_settled ->
            :already_settled
        end
      end)

    :ok
  end

  # Appends the checkpoint for the transaction about to commit — LangGraph's
  # per-step checkpoint: bumps the workflow's step and records what produced
  # it (`source`, the job `name`), the state `writes` it applied, the jobs it
  # settled (stamped with this step by `@settle_stamp`), the loop count, and
  # the state after it — stored only when written; history/2 carries it
  # forward in between.
  defp checkpoint!(workflow_id, source, name, writes) do
    state? = not is_nil(writes) or source in ["input", "replay"]

    query!(
      """
      WITH bumped AS (
        UPDATE pgqueue.workflows SET step = step + 1 WHERE id = $1 RETURNING step, state, loops
      )
      INSERT INTO pgqueue.workflow_checkpoints
        (workflow_id, step, source, name, writes, state, loops, settled)
      SELECT $1, b.step, $2, $3, $4::jsonb, CASE WHEN $5 THEN b.state END, b.loops,
        (SELECT coalesce(jsonb_object_agg(j.name, j.state), '{}'::jsonb)
           FROM pgqueue.workflow_jobs j
          WHERE j.workflow_id = $1 AND j.settled_step = b.step)
      FROM bumped b
      """,
      [workflow_id, source, name, writes_json(writes), state?]
    )

    record_event!(workflow_id, "step", nil, nil)
  end

  # An update as written: overwrite/1 markers unwrapped.
  defp writes_json(nil), do: nil

  defp writes_json(update) do
    Map.new(update, fn
      {key, %Overwrite{value: value}} -> {key, value}
      pair -> pair
    end)
  end

  # Every transaction that changes a workflow's graph or state takes this row
  # lock first. One lock order for all of them: settles, cascades and
  # operations on the same workflow serialize instead of deadlocking on each
  # other's job rows (a cancel_all locking pending rows while a settle
  # decrements them), and state writes are never lost. Returns the locked row,
  # or nil when the workflow is unknown (pruned).
  defp lock_workflow(workflow_id) do
    %{rows: rows} =
      query!(
        "SELECT state, reducers, loops, recursion_limit FROM pgqueue.workflows " <>
          "WHERE id = $1 FOR NO KEY UPDATE",
        [workflow_id]
      )

    case rows do
      [[state, reducers, loops, recursion_limit]] ->
        %{state: state, reducers: reducers, loops: loops, recursion_limit: recursion_limit}

      [] ->
        nil
    end
  end

  # Maps routing targets to the jobs they select: `{:forward, dependents}`, or
  # `{:back, jobs}` for a loop. A target names one of the routing job's
  # dependents (or a sub-workflow whose entry jobs depend on it), or else the
  # job itself or one of its ancestors. Names are tried relative to the routing
  # job's own sub-workflow first (innermost out), so a nested worker routes with
  # its local names.
  defp resolve_targets(workflow_id, name, targets) do
    namespaces = namespaces(name)
    dependents = dependent_names(workflow_id, name)
    forward = Enum.map(targets, &select_jobs(dependents, namespaces, &1))

    if Enum.all?(forward, &(&1 != [])) do
      {:forward, forward |> List.flatten() |> Enum.uniq()}
    else
      upstream = upstream_names(workflow_id, name)

      kinds =
        Enum.zip_with(targets, forward, fn
          _target, [_ | _] ->
            :forward

          target, [] ->
            case select_jobs(upstream, namespaces, target) do
              [] ->
                raise ArgumentError,
                      "#{inspect(name)} routed to #{inspect(target)}, which is not one of its " <>
                        "dependents, nor the job itself or an earlier job"

              selected ->
                {:back, selected}
            end
        end)

      if :forward in kinds do
        raise ArgumentError, "#{inspect(name)} cannot route forward and loop back at once"
      end

      {:back, kinds |> Enum.flat_map(fn {:back, selected} -> selected end) |> Enum.uniq()}
    end
  end

  defp dependent_names(workflow_id, name) do
    %{rows: rows} =
      query!(
        "SELECT name FROM pgqueue.workflow_jobs " <>
          "WHERE workflow_id = $1 AND deps @> ARRAY[$2]::text[]",
        [workflow_id, name]
      )

    Enum.map(rows, fn [dependent] -> dependent end)
  end

  # The job itself and everything it transitively depends on.
  defp upstream_names(workflow_id, name) do
    %{rows: rows} =
      query!(
        """
        WITH RECURSIVE upstream(name) AS (
          SELECT $2::text
          UNION
          SELECT dep FROM pgqueue.workflow_jobs j
          JOIN upstream u ON j.workflow_id = $1 AND j.name = u.name
          CROSS JOIN LATERAL unnest(j.deps) AS dep
        )
        SELECT name FROM upstream
        """,
        [workflow_id, name]
      )

    Enum.map(rows, fn [upstream] -> upstream end)
  end

  defp select_jobs(candidates, namespaces, target) do
    Enum.find_value(namespaces, [], fn namespace ->
      full = namespace <> target

      case Enum.filter(candidates, &(&1 == full or String.starts_with?(&1, full <> "/"))) do
        [] -> nil
        selected -> selected
      end
    end)
  end

  # "a/b/c" => ["a/b/", "a/", ""]: the job's enclosing sub-workflows, innermost
  # first, then the top level.
  defp namespaces(name) do
    parts = String.split(name, "/")

    for(count <- (length(parts) - 1)..1//-1, do: Enum.join(Enum.take(parts, count), "/") <> "/") ++
      [""]
  end

  # Tell every pending dependent that `name` settled with `status`: a
  # completion releases the dependents it routed to (`routes`, nil: all) and
  # passes over the rest, a skip passes over every dependent, and a failure the
  # dependent's policy does not ignore settles it cancelled and recurses.
  defp propagate(workflow_id, name, status, routes) do
    %{rows: rows} =
      query!(
        "SELECT name, on_cancelled, on_discarded FROM pgqueue.workflow_jobs " <>
          "WHERE workflow_id = $1 AND state = 'pending' AND deps @> ARRAY[$2]::text[]",
        [workflow_id, name]
      )

    Enum.each(rows, fn [dependent, on_cancelled, on_discarded] ->
      case edge(status, routes, dependent, on_cancelled, on_discarded) do
        :cascade -> cascade_cancel(workflow_id, dependent, name, status)
        release? -> satisfy_dependency(workflow_id, dependent, release?)
      end
    end)
  end

  # What a settled dependency means for one dependent: it releases it (true),
  # resolves without releasing it (false), or cascades its failure into it.
  defp edge("completed", nil, _dependent, _on_cancelled, _on_discarded), do: true
  defp edge("completed", routes, dependent, _on_cancelled, _on_discarded), do: dependent in routes
  defp edge("skipped", _routes, _dependent, _on_cancelled, _on_discarded), do: false
  defp edge("cancelled", _routes, _dependent, "ignore", _on_discarded), do: true
  defp edge("discarded", _routes, _dependent, _on_cancelled, "ignore"), do: true
  defp edge(_failed, _routes, _dependent, _on_cancelled, _on_discarded), do: :cascade

  # One dependency of `dependent` resolved. Once none remain it wakes — if any
  # path reached it — or is skipped.
  defp satisfy_dependency(workflow_id, dependent, release?) do
    %{rows: rows} =
      query!(
        "UPDATE pgqueue.workflow_jobs SET remaining_deps = remaining_deps - 1, " <>
          "triggered = triggered OR $3 " <>
          "WHERE workflow_id = $1 AND name = $2 AND state = 'pending' " <>
          "RETURNING remaining_deps, triggered, queue, msg_id, schedule_in, inserted_at",
        [workflow_id, dependent, release?]
      )

    case rows do
      [[0, true, queue, msg_id, schedule_in, inserted_at]] ->
        wake(queue, msg_id, schedule_in, inserted_at)

      [[0, false, queue, msg_id, _schedule_in, _inserted_at]] ->
        skip(workflow_id, dependent, queue, msg_id)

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

  # Every dependency settled and no path reached this job: settle it skipped,
  # archive its suspended message, and pass the skip on.
  defp skip(workflow_id, name, queue, msg_id) do
    query!(
      "UPDATE pgqueue.workflow_jobs SET state = 'skipped', #{@settle_stamp} " <>
        "WHERE workflow_id = $1 AND name = $2 AND state = 'pending'",
      [workflow_id, name]
    )

    Pgmq.archive(queue, msg_id, "cancelled", %{reason: "skipped: no dependency routed to it"})
    propagate(workflow_id, name, "skipped", nil)
  end

  defp cascade_cancel(workflow_id, dependent, upstream, upstream_status) do
    error = %{
      "upstream" => upstream,
      "upstream_state" => upstream_status,
      "reason" => describe({:upstream_failed, upstream, upstream_status})
    }

    fail_pending(workflow_id, dependent, "cancelled", error)
  end

  # Settles a pending job as failed from the engine side (its message never
  # ran, or is superseded): archives its message to match and passes the
  # failure on.
  defp fail_pending(workflow_id, name, status, error) do
    %{rows: rows} =
      query!(
        "UPDATE pgqueue.workflow_jobs SET state = $3, error = $4::jsonb, interrupt = NULL, " <>
          "#{@settle_stamp} WHERE workflow_id = $1 AND name = $2 AND state = 'pending' " <>
          "RETURNING queue, msg_id",
        [workflow_id, name, status, error]
      )

    case rows do
      [[queue, msg_id]] ->
        Pgmq.archive(queue, msg_id, status, %{reason: error["reason"]})
        propagate(workflow_id, name, status, nil)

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
      policies = policies(node.job.worker)

      %{
        name: node.name,
        job: stamp(node.job, workflow.id, node.name),
        deps: Map.fetch!(expanded, node.name),
        policies: policies,
        router: node.router,
        breakpoints: node.breakpoints,
        cache:
          case node.cache do
            :inherit -> policies.cache
            {:set, policy} -> policy
          end,
        sent_by: nil
      }
    end)
  end

  # The job as enqueued: args/meta JSON-normalized, meta carrying the graph
  # coordinates.
  defp stamp(%Job{} = job, workflow_id, name) do
    meta = %{"workflow_id" => workflow_id, "name" => name}
    %{job | args: json_normalize(job.args), meta: job.meta |> json_normalize() |> Map.merge(meta)}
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
      on_discarded: policy_value(opts, :on_discarded),
      cache: cache_policy(Keyword.get(opts, :cache))
    }
  end

  # A cache policy as stored with a job: %{"ttl" => seconds | nil} (nil: never
  # expires), or nil for none. Given as `true`, `[ttl: seconds]` or `false`.
  defp cache_policy(nil), do: nil
  defp cache_policy(false), do: nil
  defp cache_policy(true), do: %{"ttl" => nil}

  defp cache_policy(opts) when is_list(opts) do
    case Keyword.get(opts, :ttl) do
      ttl when is_nil(ttl) or (is_integer(ttl) and ttl > 0) -> %{"ttl" => ttl}
      other -> raise ArgumentError, "cache ttl must be a positive integer, got: #{inspect(other)}"
    end
  end

  defp cache_policy(other) do
    raise ArgumentError, "invalid cache option: #{inspect(other)}"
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

  # Step 0: the workflow as inserted, with its initial state.
  defp initial_checkpoint!(workflow_id) do
    query!(
      "INSERT INTO pgqueue.workflow_checkpoints (workflow_id, step, source, state) " <>
        "SELECT id, 0, 'input', state FROM pgqueue.workflows WHERE id = $1",
      [workflow_id]
    )

    record_event!(workflow_id, "step", nil, nil)
  end

  defp insert_workflow_row(workflow, unique_key) do
    query!(
      "INSERT INTO pgqueue.workflows (id, unique_key, context, state, reducers, " <>
        "recursion_limit) VALUES ($1, $2, $3::jsonb, $4::jsonb, $5::jsonb, $6)",
      [
        workflow.id,
        unique_key,
        json_normalize(workflow.context),
        json_normalize(workflow.state),
        workflow.reducers,
        workflow.recursion_limit
      ]
    )
  end

  defp insert_entry(workflow_id, entry) do
    job = entry.job
    payload = PgQueue.encode(job)
    delay = if entry.deps == [], do: job.schedule_in || 0, else: rescue_interval()
    {:ok, msg_id} = send_message(workflow_id, entry.name, job.queue, payload, delay)

    # The payload is stored with the job — the message is only its wake-up
    # signal — so the engine can re-run the job (a loop, a retry) whatever
    # became of the message. A root is reached by definition; a dependent only
    # once a dependency releases it (see "Routing").
    query!(
      "INSERT INTO pgqueue.workflow_jobs (workflow_id, name, queue, worker, deps, " <>
        "remaining_deps, on_cancelled, on_discarded, schedule_in, msg_id, router, triggered, " <>
        "payload, sent_by, breakpoints, cache) " <>
        "VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11::jsonb, $12, $13::jsonb, $14, $15, " <>
        "$16::jsonb)",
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
        msg_id,
        entry.router,
        entry.deps == [],
        payload,
        entry.sent_by,
        entry.breakpoints,
        entry.cache
      ]
    )

    %{job | id: msg_id}
  end

  # --- Row access -----------------------------------------------------------

  # The SELECT list and the view fields, positionally — kept in one place so
  # they cannot drift.
  @row_fields ~w(name state queue worker deps remaining_deps on_cancelled
                 on_discarded schedule_in msg_id error recorded routes sent_by
                 interrupt resumes breakpoints passed_before cache inserted_at settled_at
                 settled_step)a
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

  # Any JSON value, normalized as storing it in jsonb would (string keys).
  defp json(value), do: value |> Jason.encode!() |> Jason.decode!()

  defp normalize_deps(nil), do: []
  defp normalize_deps(deps) when is_list(deps), do: Enum.map(deps, &to_name/1)
  defp normalize_deps(dep), do: [to_name(dep)]

  # A routing decision (`:goto` or a router's return): a name, a list of
  # names, or nil/[] for none.
  defp normalize_targets(nil), do: []
  defp normalize_targets(targets) when is_list(targets), do: Enum.map(targets, &target_name/1)
  defp normalize_targets(target), do: [target_name(target)]

  defp target_name(target) when is_binary(target), do: target
  defp target_name(target) when is_atom(target) and not is_boolean(target), do: to_name(target)

  defp target_name(target) do
    raise ArgumentError, "invalid routing target: #{inspect(target)}"
  end

  # A `:send` list as `{child_name, job}` pairs: plain jobs are named by their
  # position. Only workflow workers can settle their place in the graph, and
  # names must be unique and free of the "/" namespace separator.
  defp normalize_sends(jobs) do
    pairs =
      jobs
      |> Enum.with_index()
      |> Enum.map(fn
        {%Job{} = job, index} -> {Integer.to_string(index), workflow_job!(job)}
        {{name, %Job{} = job}, _index} -> {sent_name!(name), workflow_job!(job)}
        {other, _index} -> raise ArgumentError, "cannot send #{inspect(other)}: not a job"
      end)

    case pairs |> Enum.map(&elem(&1, 0)) |> duplicates() do
      [] -> pairs
      dupes -> raise ArgumentError, "sent job names must be unique, repeated: #{inspect(dupes)}"
    end
  end

  defp sent_name!(name) do
    name = target_name(name)

    if name == "" or String.contains?(name, "/") do
      raise ArgumentError, "invalid sent job name #{inspect(name)}"
    end

    name
  end

  defp workflow_job!(%Job{worker: worker} = job) do
    if is_atom(worker) and Code.ensure_loaded?(worker) and
         function_exported?(worker, :__workflow_opts__, 0) do
      job
    else
      raise ArgumentError,
            "cannot send a #{inspect(worker)} job: only PgQueue.Workflow workers " <>
              "settle their place in the graph"
    end
  end

  defp duplicates(list) do
    list
    |> Enum.frequencies()
    |> Enum.filter(fn {_name, count} -> count > 1 end)
    |> Enum.map(&elem(&1, 0))
  end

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

defmodule PgQueue.QueueManager do
  @moduledoc false

  # Decides which queues run on this node, behind `PgQueue.start_queue/2` and
  # `stop_queue/2`. Every start and stop goes through this one process: the
  # configured queues at boot, the runtime queues `PgQueue.Discovery` finds,
  # the calls of the public API and those of other nodes, so a stop can't
  # cross a start.
  #
  # The table has a row per queue, `{name, :running | :stopped, opts}`, saying
  # what should be, with the options of its producer. `PgQueue.LocalQueues`
  # owns it, so it outlives this process. A queue in no row is one nobody
  # started here. What actually runs is each queue's supervisor, monitored:
  #
  #   * a stop marks the row and tells the producer to drain: it claims nothing
  #     more, and exits once its last job is done, which shuts its supervisor
  #     down. A producer that crashes meanwhile is restarted, and reads its row
  #     to go on draining (`current/1`);
  #   * a start during that drain tells the producer to carry on. It may be
  #     exiting already, so the queue is noted in `reopened`, and is started
  #     afresh should its supervisor go down;
  #   * every `:queue_scan_interval`, a queue that should run and doesn't
  #     (its producer crashed too often) is started again.
  #
  # With `notify: true` a change is a signal: a NOTIFY every node acts on when
  # it hears it, this one included (`change/2`). Postgres delivers signals to
  # all of them in one order, that of the commits, so calls that cross end the
  # same everywhere, and a call made in a transaction changes nothing before
  # the commit. Without it, or with `local_only: true`, the change is made here
  # at once.
  #
  # This process runs no query, and no producer it starts runs one before it is
  # up, so a start or stop never waits behind a query.

  use GenServer

  require Logger

  alias PgQueue.Config
  alias PgQueue.Notifier
  alias PgQueue.Pause
  alias PgQueue.Pgmq
  alias PgQueue.Producer
  alias PgQueue.Queues

  @table __MODULE__
  @supervisor PgQueue.QueueSupervisor

  # How long a caller waits for this node to hear its own signal (ms).
  @signal_timeout 5_000

  # The options a start signal may carry to other nodes.
  @signal_opts %{
    "concurrency" => :concurrency,
    "fifo" => :fifo,
    "poll_interval" => :poll_interval,
    "job_timeout" => :job_timeout,
    "heartbeat" => :heartbeat
  }

  # ── Public API ──

  @spec start_queue(Pgmq.queue(), keyword()) ::
          :ok | {:error, :unknown_queue | :not_running | :start_failed}
  def start_queue(queue, opts) do
    name = queue |> Queues.validate_name!() |> to_string()
    {local_only, opts} = Keyword.pop(opts, :local_only, false)
    Queues.validate_start_opts!(opts)
    signal? = signal?(local_only)

    with :ok <- call({:check, name, opts}) do
      if exists?(name, signal?) do
        # A node without configured queues may never have created the table
        # every claim reads.
        Pause.ensure_table(Config.repo())
        change({:start, name, opts}, signal?)
      else
        {:error, :unknown_queue}
      end
    else
      {:error, :not_running} -> {:error, :not_running}
      {:error, why} -> raise ArgumentError, "queue #{inspect(name)} #{why}"
    end
  end

  @spec stop_queue(Pgmq.queue(), keyword()) :: :ok | {:error, :not_running}
  def stop_queue(queue, opts) do
    name = queue |> Queues.validate_name!() |> to_string()
    opts = Keyword.validate!(opts, local_only: false)

    if Process.whereis(__MODULE__),
      do: change({:stop, name}, signal?(opts[:local_only])),
      else: {:error, :not_running}
  end

  defp signal?(local_only), do: not local_only and Config.fetch!(:notify)

  # A start made at once, inside the transaction that created the queue, would
  # run a queue no other process sees yet: the notifier would not cover it, and
  # discovery would take it for a dropped one. So the queue must be there for
  # another process too. A signal arrives after the commit.
  defp exists?(name, signal?) do
    Pgmq.exists?(name) and
      (signal? or not Config.repo().in_transaction?() or
         Task.await(Task.async(fn -> Pgmq.exists?(name) end)))
  end

  defp change(request, false), do: call(request)

  # In a transaction the signal leaves with the commit, so there is nothing to
  # wait for yet. Outside one, the caller waits until this node made the
  # change, and gets its result.
  defp change(request, true) do
    # Unique, as Postgres delivers equal payloads of a transaction only once.
    id = Base.encode16(:crypto.strong_rand_bytes(8))

    if Config.repo().in_transaction?() do
      send_signal(id, request)
    else
      # Asked before the signal is sent, which may come back at once.
      reply = :gen_server.send_request(__MODULE__, {:await, id, request})

      try do
        send_signal(id, request)
      catch
        # The database is away: nothing changed anywhere. The answer is taken
        # all the same, so that none is left in the caller's inbox.
        kind, reason ->
          GenServer.cast(__MODULE__, {:forget, id})
          _ = :gen_server.receive_response(reply, :infinity)
          :erlang.raise(kind, reason, __STACKTRACE__)
      end

      case :gen_server.receive_response(reply, :infinity) do
        {:reply, result} -> result
        {:error, {:noproc, _server}} -> {:error, :not_running}
        {:error, {reason, _server}} -> exit({reason, {__MODULE__, :change, [request, true]}})
      end
    end
  end

  defp send_signal(id, request) do
    {action, name, opts} =
      case request do
        {:start, name, opts} -> {"start_queue", name, opts}
        {:stop, name} -> {"stop_queue", name, []}
      end

    %{id: id, action: action, queue: name, opts: Map.new(opts)}
    |> Jason.encode!()
    |> Pgmq.signal()
  end

  defp call(request) do
    GenServer.call(__MODULE__, request, :infinity)
  catch
    :exit, {:noproc, _call} -> {:error, :not_running}
  end

  # ── For the other processes ──

  @doc false
  # Called by `PgQueue.LocalQueues`, which thereby owns the table.
  def create_table do
    :ets.new(@table, [:named_table, :public, read_concurrency: true])
    :ok
  end

  @doc false
  # A change asked for on some node, this one included, as `PgQueue.Notifier`
  # received it.
  @spec signal(String.t()) :: :ok
  def signal(payload), do: GenServer.cast(__MODULE__, {:signal, payload})

  @doc false
  @spec stopped?(Pgmq.queue()) :: boolean()
  def stopped?(queue), do: match?({:stopped, _opts}, lookup(to_string(queue)))

  @doc false
  # What a starting producer goes by: the options now in force for its queue,
  # which a start since its supervisor was started may have changed, and
  # whether it is stopping. Read once the producer has its name, so a stop
  # either is seen here or reaches the producer as a message.
  @spec current(keyword()) :: {:running | :stopped, keyword()}
  def current(opts), do: lookup(to_string(opts[:queue])) || {:running, opts}

  @doc false
  # The queues that should run here, including one waiting to be started again.
  @spec wanted() :: [String.t()]
  def wanted, do: :ets.select(@table, [{{:"$1", :running, :_}, [], [:"$1"]}])

  @doc false
  # Of those, the ones that do.
  @spec running() :: MapSet.t(String.t())
  def running, do: GenServer.call(__MODULE__, :running, :infinity)

  @doc false
  # Starts a queue `PgQueue.Discovery` found, unless it was stopped here.
  @spec run(String.t()) :: :ok | :stopped | {:error, term()}
  def run(name), do: GenServer.call(__MODULE__, {:run, name}, :infinity)

  @doc false
  # Stops a queue that no longer exists. Its jobs have nothing left to
  # acknowledge, so this waits for none.
  @spec dropped(String.t()) :: :ok
  def dropped(name), do: GenServer.call(__MODULE__, {:dropped, name}, :infinity)

  # ── Server ──

  def start_link(opts), do: GenServer.start_link(__MODULE__, opts, name: __MODULE__)

  @impl true
  def init(opts) do
    state = %{
      queues: Keyword.fetch!(opts, :queues),
      check_interval: Keyword.get(opts, :scan_interval, Config.fetch!(:queue_scan_interval)),
      poll_interval: Keyword.get(opts, :poll_interval, Config.fetch!(:poll_interval)),
      job_timeout: Keyword.get(opts, :job_timeout, Config.fetch!(:job_timeout)),
      heartbeat: Keyword.get(opts, :heartbeat, Config.fetch!(:heartbeat)),
      notify: Keyword.get(opts, :notify, Config.fetch!(:notify)),
      signal_timeout: Keyword.get(opts, :signal_timeout, @signal_timeout),
      # signal id => {caller, request, timer}, for the callers on this node
      # waiting for their signal to come back
      awaited: %{},
      # name => {supervisor, monitor}, for every queue supervisor alive
      supervisors: %{},
      # Queues started again while they were stopping.
      reopened: MapSet.new()
    }

    for {queue, _opts} <- state.queues.exact, name = to_string(queue), lookup(name) == nil do
      put(name, :running, producer_opts(state, name))
    end

    state = Enum.reduce(running_supervisors(), state, &adopt/2)
    schedule(state.check_interval)
    {:ok, start_missing(state)}
  end

  # Whether the options given for a queue fit those it gets from the config.
  # Asked before the change, so that the caller gets the error.
  @impl true
  def handle_call({:check, name, given}, _from, state),
    do: {:reply, check(producer_opts(state, name, given)), state}

  def handle_call({:start, name, given}, _from, state) do
    opts = producer_opts(state, name, given)

    if match?({:running, _opts}, lookup(name)) and is_map_key(state.supervisors, name) do
      {:reply, :ok, state}
    else
      # Another node checked them against its own config, which may differ.
      case check(opts) do
        :ok ->
          {reply, state} = start(state, name, opts)
          {:reply, reply, state}

        {:error, why} ->
          Logger.error("PgQueue: could not start queue #{name}: it #{why}")
          {:reply, {:error, :start_failed}, state}
      end
    end
  end

  def handle_call({:stop, name}, _from, state), do: {:reply, :ok, stop(state, name)}

  def handle_call({:run, name}, _from, state) do
    case lookup(name) do
      {:stopped, _opts} ->
        {:reply, :stopped, state}

      {:running, _opts} when is_map_key(state.supervisors, name) ->
        {:reply, :ok, state}

      row ->
        # A queue started with options of its own keeps them.
        opts = if row, do: elem(row, 1), else: producer_opts(state, name)
        {reply, state} = start(state, name, opts)
        {:reply, reply, state}
    end
  end

  def handle_call({:dropped, name}, _from, state) do
    {:reply, :ok, if(stopped?(name), do: state, else: drop(state, name))}
  end

  def handle_call(:running, _from, state) do
    {:reply, MapSet.new(Enum.filter(wanted(), &is_map_key(state.supervisors, &1))), state}
  end

  # Answered once the signal is heard, or by the timer.
  def handle_call({:await, id, request}, from, state) do
    timer = Process.send_after(self(), {:unheard, id}, state.signal_timeout)
    {:noreply, put_in(state.awaited[id], {from, request, timer})}
  end

  @impl true
  def handle_cast({:signal, payload}, state) do
    case decode_signal(payload) do
      {id, request} ->
        {:reply, reply, state} = handle_call(request, nil, state)
        {:noreply, answer(state, id, reply)}

      # From a newer version during a rolling deploy, say.
      :unknown ->
        Logger.warning("PgQueue: ignored a signal this version does not know: #{payload}")
        {:noreply, state}
    end
  end

  def handle_cast({:forget, id}, state), do: {:noreply, answer(state, id, :not_sent)}

  @impl true
  def handle_info({:DOWN, ref, :process, _pid, _reason}, state) do
    case Enum.find(state.supervisors, fn {_name, {_pid, monitor}} -> monitor == ref end) do
      {name, _supervisor} ->
        reopened? = MapSet.member?(state.reopened, name)

        state = %{
          state
          | supervisors: Map.delete(state.supervisors, name),
            reopened: MapSet.delete(state.reopened, name)
        }

        {:noreply, if(reopened?, do: launch(state, name), else: state)}

      nil ->
        {:noreply, state}
    end
  end

  def handle_info(:check, state) do
    schedule(state.check_interval)
    {:noreply, start_missing(state)}
  end

  # Our own signal did not come back: the notifier's connection is down. The
  # caller asked this node for the change, so it is made all the same.
  def handle_info({:unheard, id}, state) when is_map_key(state.awaited, id) do
    {_from, request, _timer} = state.awaited[id]

    Logger.warning(
      "PgQueue: did not hear our own signal, making the change here: #{inspect(request)}"
    )

    {:reply, reply, state} = handle_call(request, nil, state)
    {:noreply, answer(state, id, reply)}
  end

  def handle_info(_msg, state), do: {:noreply, state}

  defp answer(state, id, reply) do
    {waiting, awaited} = Map.pop(state.awaited, id)

    with {from, _request, timer} <- waiting do
      Process.cancel_timer(timer)
      GenServer.reply(from, reply)
    end

    %{state | awaited: awaited}
  end

  # ── Starting and stopping ──

  defp check(opts), do: Queues.check_heartbeat(opts[:heartbeat], opts[:job_timeout])

  defp start(state, name, opts) do
    put(name, :running, opts)

    state =
      if is_map_key(state.supervisors, name) do
        tell(opts, {:reopen, opts})
        listen(state, opts)
        %{state | reopened: MapSet.put(state.reopened, name)}
      else
        launch(state, name)
      end

    if is_map_key(state.supervisors, name) do
      Logger.info("PgQueue: started queue #{name}")
      {:ok, state}
    else
      {{:error, :start_failed}, state}
    end
  end

  # Whatever starts a queue tells the notifier, which may have restarted, or
  # been told of a stop, since the queue last ran.
  defp listen(state, opts), do: if(state.notify, do: Notifier.add_queue(opts[:queue]))

  # Marked even when it doesn't run here: a runtime queue discovery has yet to
  # find must not start afterwards.
  defp stop(state, name) do
    case lookup(name) do
      {:stopped, _opts} ->
        state

      row ->
        opts = if row, do: elem(row, 1), else: producer_opts(state, name)
        put(name, :stopped, opts)
        tell(opts, :drain)
        if state.notify, do: Notifier.remove_queue(opts[:queue])
        Logger.info("PgQueue: stopped queue #{name}; its running jobs finish")
        %{state | reopened: MapSet.delete(state.reopened, name)}
    end
  end

  # The producer is told first, as the shutdown below would have it stop its
  # jobs and hand them back to a queue that is gone.
  defp drop(state, name) do
    with {_status, opts} <- lookup(name), do: tell(opts, :dropped)
    :ets.delete(@table, name)
    {supervisor, supervisors} = Map.pop(state.supervisors, name)

    with {pid, monitor} <- supervisor do
      Process.demonitor(monitor, [:flush])
      DynamicSupervisor.terminate_child(@supervisor, pid)
    end

    if state.notify, do: Notifier.remove_queue(name)
    %{state | supervisors: supervisors, reopened: MapSet.delete(state.reopened, name)}
  end

  defp start_missing(state) do
    wanted()
    |> Enum.reject(&is_map_key(state.supervisors, &1))
    |> Enum.reduce(state, &launch(&2, &1))
  end

  defp launch(state, name) do
    {_status, opts} = lookup(name)

    case DynamicSupervisor.start_child(@supervisor, queue_supervisor(name, opts)) do
      {:ok, pid} ->
        listen(state, opts)
        monitor(state, name, pid)

      {:error, reason} ->
        Logger.warning("PgQueue: could not start queue #{name}: #{inspect(reason)}")
        state
    end
  end

  # A supervisor per queue, so a producer's crashes spend only its own queue's
  # restart budget. Temporary: once that is spent the queue stops, neither
  # restarted nor counted by PgQueue.QueueSupervisor, until the next check. The
  # producer is restarted when it crashes, and takes the supervisor down with
  # it when it exits normally, which it does only once drained or dropped.
  defp queue_supervisor(name, opts) do
    producer =
      Supervisor.child_spec({Producer, opts}, restart: :transient, significant: true)

    supervisor_opts = [
      strategy: :one_for_one,
      auto_shutdown: :any_significant,
      name: {:via, Registry, {PgQueue.Registry, {:queue, name}}}
    ]

    %{
      id: name,
      start: {Supervisor, :start_link, [[producer], supervisor_opts]},
      type: :supervisor,
      restart: :temporary
    }
  end

  defp monitor(state, name, pid),
    do: put_in(state.supervisors[name], {pid, Process.monitor(pid)})

  # After a restart of this process: takes over the queues still running, and
  # repeats what the last start or stop told each, in case it never did.
  defp adopt({name, pid}, state) do
    case lookup(name) do
      {:running, opts} -> tell(opts, {:reopen, opts})
      {:stopped, opts} -> tell(opts, :drain)
      nil -> :ok
    end

    monitor(state, name, pid)
  end

  defp running_supervisors do
    for {_id, pid, _type, _modules} <- DynamicSupervisor.which_children(@supervisor),
        is_pid(pid),
        {:queue, name} <- Registry.keys(PgQueue.Registry, pid),
        do: {name, pid}
  end

  # A producer being restarted hears nothing: it reads its row (`current/1`).
  defp tell(opts, message) do
    for {pid, _value} <- Registry.lookup(PgQueue.Registry, {:producer, opts[:queue]}),
        do: send(pid, message)

    :ok
  end

  @doc false
  # The options of `name`'s producer: what `start_queue/2` was given, over the
  # entry the config has for the queue, over the global settings. A configured
  # queue goes by the name its entry has (an atom, usually), any other by its
  # string, on every node alike.
  def producer_opts(state, name, given \\ []) do
    exact = Queues.exact_entry(state.queues, name)

    {queue, entry} =
      exact || {name, Queues.prefix_match(state.queues, name) || Queues.default_opts()}

    entry = Keyword.merge(entry, given)

    [
      queue: queue,
      concurrency: entry[:concurrency],
      fifo: entry[:fifo],
      poll_interval: entry[:poll_interval] || state.poll_interval,
      job_timeout: entry[:job_timeout] || state.job_timeout,
      heartbeat: entry[:heartbeat] || state.heartbeat,
      # Nothing here may create a queue the config does not name: its owner
      # may drop it at any time.
      runtime: exact == nil
    ]
  end

  # ── Signals ──

  defp decode_signal(payload) do
    signal = Jason.decode!(payload)
    name = Queues.validate_name!(signal["queue"])

    case signal["action"] do
      "start_queue" -> {signal["id"], {:start, name, signal_opts!(signal["opts"])}}
      "stop_queue" -> {signal["id"], {:stop, name}}
      _other -> :unknown
    end
  rescue
    _error -> :unknown
  end

  defp signal_opts!(opts) do
    opts
    |> Enum.map(fn
      {"job_timeout", "infinity"} -> {:job_timeout, :infinity}
      {key, value} -> {Map.fetch!(@signal_opts, key), value}
    end)
    |> tap(&Queues.validate_start_opts!/1)
  end

  # ── Table ──

  defp put(name, status, opts), do: :ets.insert(@table, {name, status, opts})

  defp lookup(name) do
    case :ets.lookup(@table, name) do
      [{_name, status, opts}] -> {status, opts}
      [] -> nil
    end
  rescue
    # No table: no queues run on this node (yet).
    ArgumentError -> nil
  end

  defp schedule(interval), do: Process.send_after(self(), :check, interval)
end

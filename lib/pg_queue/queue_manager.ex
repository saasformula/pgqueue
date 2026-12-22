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
  # This process runs no query itself, so a start or stop never waits behind
  # one while the database is away.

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

  # The options a start signal may carry to other nodes.
  @signal_opts %{
    "concurrency" => :concurrency,
    "fifo" => :fifo,
    "poll_interval" => :poll_interval,
    "job_timeout" => :job_timeout
  }

  # ── Public API ──

  @spec start_queue(Pgmq.queue(), keyword()) ::
          :ok | {:error, :unknown_queue | :not_running | :start_failed}
  def start_queue(queue, opts) do
    name = queue |> Queues.validate_name!() |> to_string()
    {local_only, opts} = Keyword.pop(opts, :local_only, false)
    Queues.validate_start_opts!(opts)

    cond do
      Process.whereis(__MODULE__) == nil ->
        {:error, :not_running}

      not Pgmq.exists?(name) ->
        {:error, :unknown_queue}

      true ->
        # A node without configured queues may never have created the table
        # every claim reads.
        Pause.ensure_table(Config.repo())
        unless local_only, do: broadcast("start_queue", name, opts)
        call({:start, name, opts})
    end
  end

  @spec stop_queue(Pgmq.queue(), keyword()) :: :ok | {:error, :not_running}
  def stop_queue(queue, opts) do
    name = queue |> Queues.validate_name!() |> to_string()
    opts = Keyword.validate!(opts, local_only: false)

    if Process.whereis(__MODULE__) do
      unless opts[:local_only], do: broadcast("stop_queue", name, [])
      call({:stop, name})
    else
      {:error, :not_running}
    end
  end

  # Sent before the change is made here, so a call that raises (the database
  # is away) changed nothing anywhere. Our own notifier hears it too, and
  # skips it by its `origin`: it arrives later than the change made here, and
  # could undo a newer one.
  defp broadcast(action, name, opts) do
    if Config.fetch!(:notify) do
      %{action: action, queue: name, opts: Map.new(opts), origin: instance()}
      |> Jason.encode!()
      |> Pgmq.signal()
    end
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
    # Tells this node's signals from the others': `node()` can't, since nodes
    # that aren't distributed all share one name.
    :ets.insert(@table, {:instance, Base.encode16(:crypto.strong_rand_bytes(8))})
    :ok
  end

  @doc false
  # A change made on some node, as `PgQueue.Notifier` received it.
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
      notify: Keyword.get(opts, :notify, Config.fetch!(:notify)),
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

  @impl true
  def handle_call({:start, name, given}, _from, state) do
    if match?({:running, _opts}, lookup(name)) and is_map_key(state.supervisors, name) do
      {:reply, :ok, state}
    else
      {reply, state} = start(state, name, producer_opts(state, name, given))
      {:reply, reply, state}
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

  @impl true
  def handle_cast({:signal, payload}, state) do
    case decode_signal(payload) do
      {:start, name, given} ->
        {:reply, _reply, state} = handle_call({:start, name, given}, nil, state)
        {:noreply, state}

      {:stop, name} ->
        {:noreply, stop(state, name)}

      :own ->
        {:noreply, state}

      # From a newer version during a rolling deploy, say.
      :unknown ->
        Logger.warning("PgQueue: ignored a signal this version does not know: #{payload}")
        {:noreply, state}
    end
  end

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

  def handle_info(_msg, state), do: {:noreply, state}

  # ── Starting and stopping ──

  defp start(state, name, opts) do
    put(name, :running, opts)

    state =
      if is_map_key(state.supervisors, name) do
        tell(opts, {:reopen, opts})
        %{state | reopened: MapSet.put(state.reopened, name)}
      else
        launch(state, name)
      end

    cond do
      not is_map_key(state.supervisors, name) ->
        {{:error, :start_failed}, state}

      true ->
        if state.notify, do: Notifier.add_queue(opts[:queue])
        Logger.info("PgQueue: started queue #{name}")
        {:ok, state}
    end
  end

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

  defp drop(state, name) do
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
  # it when it exits normally, which it does only once drained.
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
      # Nothing here may create a queue the config does not name: its owner
      # may drop it at any time.
      runtime: exact == nil
    ]
  end

  # ── Signals ──

  defp decode_signal(payload) do
    signal = Jason.decode!(payload)

    if signal["origin"] == instance() do
      :own
    else
      name = Queues.validate_name!(signal["queue"])

      case signal["action"] do
        "start_queue" -> {:start, name, signal_opts!(signal["opts"])}
        "stop_queue" -> {:stop, name}
        _other -> :unknown
      end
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

  defp instance, do: :ets.lookup_element(@table, :instance, 2)

  defp schedule(interval), do: Process.send_after(self(), :check, interval)
end

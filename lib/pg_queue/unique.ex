defmodule PgQueue.Unique do
  @moduledoc """
  Unique jobs, like Oban's `unique` option: a job enqueued with `unique:` is
  not inserted while another job with the same key counts, and
  `PgQueue.insert/2` returns `{:ok, job}` with `conflict?: true` and the `id`
  of the message that holds the key instead.

      use PgQueue.Worker, queue: :mailers, unique: [period: :infinity, keys: [:attempt_id]]

      # or per job, replacing the worker's (`unique: false` turns it off):
      MyApp.SyncJob.new(%{account_id: 42}, unique: [states: :incomplete])

  ## Options

    * `:fields` - what the key is made of, among `:worker`, `:args`,
      `:metadata` (Oban's `:meta`) and `:queue` (default
      `[:worker, :queue, :args]`). Uniqueness is always within a queue,
      `:queue` or not: the key lives in the queue's tables.
    * `:keys` - only these keys of `args` (and of `metadata`, when it is one of
      the fields); default all of them. A key a job lacks is left out of its
      key, not a wildcard.
    * `:states` - which other jobs count: `:incomplete`, the jobs still on
      the queue; `:successful` (the default), those and the completed ones;
      `:all`, those and the cancelled and discarded ones too. A list of
      Oban's state names works as well, as long as it names every state a
      queued job can be in (`:scheduled`, `:available`, `:executing` and
      `:retryable`).
    * `:period` - how long a finished job keeps counting, from when it was
      enqueued: seconds, `{amount, unit}` (`:second` to `:week`) or
      `:infinity` (default `60`).
    * `:timestamp` - `:inserted_at`, the only one: a period starts when the
      job was enqueued.

  `unique: true` is all the defaults with `period: :infinity`. A worker's
  options are checked as it compiles, a job's own as `new/2` builds it.

  `PgQueue.insert_all/2` checks each unique job the same way, one at a time
  between the batches of the other jobs: one whose key is held, by an
  earlier job in the same list too, comes back with `conflict?: true`.

  ## What counts

    * A job still on the queue — waiting, scheduled, running, in a retry's
      backoff or snoozed — always counts, however old: the queue holds at
      most one job per key. (Oban lets one older than `:period` through.)
    * A finished job counts while the archive holds it, if it was enqueued
      within `:period` and its outcome is among `:states`. The pruner bounds
      even `period: :infinity`: past `prune_max_age` the job is gone and no
      longer counts, as with Oban's pruner. A job archived without an
      outcome, as by calling `pgmq.archive` directly, counts under any
      `:states` that count finished jobs.
    * A job that completes under `ack: :delete` or `ack: :ignore` leaves
      no archive row (a cancelled or discarded one is always archived), so
      `:states` that count completed jobs (`:successful`, the default, and
      `:all`) need the default `ack: :archive`: `use PgQueue.Worker` and
      `new/2` raise on the combination. `states: :incomplete`, or a list
      adding only `:cancelled` and `:discarded` to the queued states, works
      with any `ack`.
    * Only jobs enqueued with a key count: a job enqueued without `unique:`
      is nobody's duplicate, and changing a worker's `:fields` or `:keys`
      changes its keys.
    * Under `testing: :inline` every job runs: there is no queue to compare
      with. `:manual` enqueues, so uniqueness applies.

  ## How it is enforced

  The key is a UUIDv8 made from the SHA-256 of the covered fields as
  canonical JSON (object keys sorted; see `uuid_v8/1`), carried in the
  message's `x-pgqueue-unique` header. Each queue has two partial indexes, on
  the key as a `uuid`, over the messages that carry one: a unique index on
  the queue table, which is what keeps one queued job per key, and an index
  on the archive by key and `enqueued_at`, which finds the finished ones. A
  job without a key has no entry in either and pays nothing: it is enqueued
  with `pgmq.send` as ever.

  A unique insert is one `INSERT ... ON CONFLICT DO NOTHING` statement: it
  inserts the job, or returns the id of the job holding the key, with no
  transaction or advisory lock of its own. When `:states` count finished
  jobs, that statement also looks in the archive, and a second one looks
  again, in the caller's transaction or one of its own: a job archived while
  the insert waited on its queue row is in neither of the first statement's
  views, and the second withdraws the new job before anyone can see it. Both
  rely on Postgres's default `READ COMMITTED` isolation.

  ## Indexes on existing queues

  `PgQueue.Pgmq.create/1` and `PgQueue.Migration.up/1` create both indexes
  when they are missing, and `PgQueue.Initializer` runs `create/1` for every
  configured queue at boot, so the first boot after an upgrade builds them.
  That build holds the queue's writes while it reads the archive, and the boot
  of every node waits for it, however long it takes: on a large archive, build
  them first with `PgQueue.Migration.up_unique_indexes/1` and
  `concurrently: true`. A unique insert on a queue created some other way
  raises until `PgQueue.Pgmq.create/1` has run on it.

  Boot leaves alone the queues created at runtime, which a `prefix:` entry
  covers. One created before pgqueue had unique jobs has no such indexes, and
  unique inserts on it raise: drain it, drop it with `PgQueue.Pgmq.drop/1` and
  create it again with `PgQueue.Pgmq.create/1`. Dropping a queue deletes its
  archive too, and any job still on it.
  """

  alias PgQueue.Job

  @typedoc "A job's unique options, normalized: what its key covers and which finished jobs count."
  @type t :: %{
          fields: [:worker | :args | :metadata],
          keys: [String.t()],
          period: pos_integer() | :infinity,
          finished: [String.t()]
        }

  @defaults [
    fields: [:worker, :queue, :args],
    keys: [],
    period: 60,
    states: :successful,
    timestamp: :inserted_at
  ]

  # The fields a key can cover, in the order it lists them. The queue's own
  # tables scope its keys, so `:queue` needs no place in them.
  @key_fields [:worker, :args, :metadata]

  # The name each field has in a key: the one the message stores it under, as
  # `PgQueue.encode/1` writes it. Renaming one changes every key that covers it.
  @stored_names %{worker: "worker", args: "args", metadata: "meta"}

  # Oban's job states: those of a job still on the queue, which the queue's
  # unique index cannot tell apart, and those of a finished one, with the
  # status its archived message records. `:suspended` (Oban Pro's held
  # workflow jobs) has no counterpart, and is accepted in a list as a no-op.
  @queued_states [:scheduled, :available, :executing, :retryable]
  @finished_states [completed: "completed", cancelled: "cancelled", discarded: "discarded"]
  @states @queued_states ++ Keyword.keys(@finished_states) ++ [:suspended]

  @units [
    second: 1,
    seconds: 1,
    minute: 60,
    minutes: 60,
    hour: 3_600,
    hours: 3_600,
    day: 86_400,
    days: 86_400,
    week: 604_800,
    weeks: 604_800
  ]

  @doc """
  The key `PgQueue.insert/2` stores for `job`, made of the fields its unique
  options cover. Equal args give equal keys whatever their order, and
  whether their keys are atoms or strings.
  """
  @spec key(Job.t()) :: String.t()
  def key(%Job{unique: %{fields: fields, keys: keys}} = job) do
    covered = Map.new(fields, &{@stored_names[&1], value(job, &1, keys)})

    uuid_v8(canonical(covered))
  end

  @doc """
  The UUIDv8 (RFC 9562) of `data`: the first 128 bits of its SHA-256, with the
  version and variant bits set. The same data always gives the same UUID.

      iex> PgQueue.Unique.uuid_v8("pgqueue")
      "66eafb31-f3df-84b5-94d2-eedb85cb4920"
  """
  @spec uuid_v8(iodata()) :: String.t()
  def uuid_v8(data) do
    <<a::48, _version::4, b::12, _variant::2, c::62, _rest::binary>> = :crypto.hash(:sha256, data)

    <<p1::binary-size(8), p2::binary-size(4), p3::binary-size(4), p4::binary-size(4), p5::binary>> =
      Base.encode16(<<a::48, 8::4, b::12, 2::2, c::62>>, case: :lower)

    Enum.join([p1, p2, p3, p4, p5], "-")
  end

  defp value(%Job{worker: worker}, :worker, _keys), do: to_string(worker)
  defp value(%Job{} = job, field, []), do: Map.fetch!(job, field) || %{}

  defp value(%Job{} = job, field, keys) do
    (Map.fetch!(job, field) || %{})
    |> Map.new(fn {key, value} -> {to_string(key), value} end)
    |> Map.take(keys)
  end

  # JSON with every object's keys sorted, so equal values encode alike —
  # and hash alike — whatever their map order. Changing it changes every
  # key, and lets a job already queued under the old one be enqueued again.
  defp canonical(map) when is_map(map) and not is_struct(map) do
    members =
      map
      |> Enum.map(fn {key, value} -> {to_string(key), value} end)
      |> Enum.sort_by(&elem(&1, 0))
      |> Enum.map(fn {key, value} -> [Jason.encode_to_iodata!(key), ?:, canonical(value)] end)

    [?{, Enum.intersperse(members, ?,), ?}]
  end

  defp canonical(list) when is_list(list),
    do: [?[, list |> Enum.map(&canonical/1) |> Enum.intersperse(?,), ?]]

  defp canonical(value), do: Jason.encode_to_iodata!(value)

  # ── Options ──

  @doc false
  # A `unique:` option, checked and normalized into what a job carries;
  # `nil` for a job that is not unique. `ack` is the job's acknowledgement.
  @spec normalize!(term(), Job.ack()) :: t() | nil
  def normalize!(unique, ack \\ :archive)

  def normalize!(unique, _ack) when unique in [nil, false], do: nil
  def normalize!(true, ack), do: normalize!([period: :infinity], ack)

  def normalize!(%{fields: _, keys: _, period: _, finished: _} = unique, ack),
    do: check_ack!(unique, ack)

  def normalize!([], _ack), do: invalid!("an empty list is not allowed, use true")

  def normalize!(opts, ack) when is_list(opts) do
    opts = options!(opts)
    fields = fields!(opts[:fields])
    timestamp!(opts[:timestamp])

    check_ack!(
      %{
        fields: fields,
        keys: keys!(opts[:keys], fields),
        period: period!(opts[:period]),
        finished: finished!(opts[:states])
      },
      ack
    )
  end

  def normalize!(other, _ack),
    do: invalid!("must be true, false, nil or a keyword list, got: #{inspect(other)}")

  @doc false
  # A job's unique options: its own when `new/2` was given some, otherwise
  # its worker's — checked against the job's acknowledgement either way.
  @spec __resolve__({:ok, term()} | :error, t() | nil, Job.ack()) :: t() | nil
  def __resolve__({:ok, unique}, _worker_unique, ack), do: normalize!(unique, ack)
  def __resolve__(:error, nil, _ack), do: nil
  def __resolve__(:error, unique, ack), do: check_ack!(unique, ack)

  defp options!(opts) do
    with true <- Keyword.keyword?(opts),
         {:ok, opts} <- Keyword.validate(opts, @defaults) do
      opts
    else
      false ->
        invalid!("must be a keyword list, got: #{inspect(opts)}")

      {:error, unknown} ->
        invalid!(
          "unknown option(s) #{inspect(unknown)}; the options are " <>
            inspect(Keyword.keys(@defaults))
        )
    end
  end

  defp fields!([_ | _] = fields) do
    if Enum.all?(fields, &(&1 in [:queue | @key_fields])),
      do: Enum.filter(@key_fields, &(&1 in fields)),
      else: invalid!(:fields, "a list of :worker, :queue, :args and :metadata", fields)
  end

  defp fields!(fields),
    do: invalid!(:fields, "a list of :worker, :queue, :args and :metadata", fields)

  defp keys!([], _fields), do: []

  defp keys!([_ | _] = keys, fields) do
    cond do
      not Enum.all?(keys, &(is_atom(&1) or is_binary(&1))) ->
        invalid!(:keys, "a list of atoms or strings", keys)

      :args not in fields and :metadata not in fields ->
        invalid!(:keys, "used with :args or :metadata among the :fields", keys)

      true ->
        keys |> Enum.map(&to_string/1) |> Enum.uniq()
    end
  end

  defp keys!(keys, _fields), do: invalid!(:keys, "a list of atoms or strings", keys)

  defp period!(:infinity), do: :infinity
  defp period!(seconds) when is_integer(seconds) and seconds > 0, do: seconds

  defp period!({amount, unit} = period) when is_integer(amount) and amount > 0 do
    case Keyword.fetch(@units, unit) do
      {:ok, seconds} -> amount * seconds
      :error -> invalid_period!(period)
    end
  end

  defp period!(period), do: invalid_period!(period)

  defp invalid_period!(period),
    do: invalid!(:period, "a positive number of seconds, {amount, unit} or :infinity", period)

  defp finished!(:incomplete), do: []
  defp finished!(:successful), do: ["completed"]
  defp finished!(:all), do: Keyword.values(@finished_states)

  defp finished!(:scheduled) do
    invalid!(
      "states: :scheduled is not supported: a job still on the queue always counts, " <>
        "whatever its state (one unique index covers them all) — use :incomplete"
    )
  end

  defp finished!([_ | _] = states) do
    cond do
      not Enum.all?(states, &(&1 in @states)) ->
        invalid!(:states, "a list of #{inspect(@states)}", states)

      not Enum.all?(@queued_states, &(&1 in states)) ->
        invalid!(
          "states must name every state a queued job can be in, #{inspect(@queued_states)}: " <>
            "a job still on the queue always counts, whatever its state; got: #{inspect(states)}"
        )

      true ->
        for {state, status} <- @finished_states, state in states, do: status
    end
  end

  defp finished!(states),
    do: invalid!(:states, ":incomplete, :successful, :all or a list of job states", states)

  defp timestamp!(:inserted_at), do: :ok

  defp timestamp!(:scheduled_at) do
    invalid!("timestamp: :scheduled_at is not supported: a period starts when a job is enqueued")
  end

  defp timestamp!(timestamp), do: invalid!(:timestamp, ":inserted_at", timestamp)

  # A job completed under `:delete` or `:ignore` leaves no archive row to
  # compare with; cancelled and discarded ones are archived under any ack.
  defp check_ack!(%{finished: finished} = unique, ack) when ack in [:delete, :ignore] do
    if "completed" in finished do
      invalid!(
        "states that count completed jobs need ack: :archive, since a job completed " <>
          "under ack: #{inspect(ack)} leaves nothing to compare with; use states: :incomplete, " <>
          "or add only :cancelled and :discarded to the queued states"
      )
    end

    unique
  end

  defp check_ack!(unique, _ack), do: unique

  defp invalid!(option, expected, value),
    do: invalid!("#{inspect(option)} must be #{expected}, got: #{inspect(value)}")

  defp invalid!(message), do: raise(ArgumentError, "PgQueue: unique " <> message)
end

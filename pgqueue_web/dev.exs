# A standalone dashboard over a local database, with workers that keep it
# busy: jobs that succeed, fail and retry, snooze, run long, get cancelled or
# discarded, plus scheduled ones and a queue created at runtime.
#
#     cd pgqueue_web && mix dev
#
# then open http://localhost:4010. PGHOST, PGUSER and PGPASSWORD override the
# database defaults in config/dev.exs; PORT the port.

Logger.configure(level: :info)

defmodule PgQueue.Web.DevRepo do
  use Ecto.Repo, otp_app: :pgqueue_web, adapter: Ecto.Adapters.Postgres
end

defmodule Dev.Workers.Mailer do
  use PgQueue.Worker, queue: :mailers, max_attempts: 5, backoff: [initial: 3, max: 30]

  @impl true
  def perform(%PgQueue.Job{}) do
    Process.sleep(Enum.random(300..2_500))
    if :rand.uniform(10) == 1, do: {:error, :smtp_timeout}, else: :ok
  end
end

defmodule Dev.Workers.Webhook do
  use PgQueue.Worker,
    queue: :webhooks,
    max_attempts: 4,
    backoff: [initial: 5, factor: 2, max: 60, jitter: false]

  @impl true
  def perform(%PgQueue.Job{}) do
    Process.sleep(Enum.random(200..1_500))

    case :rand.uniform(10) do
      n when n <= 3 -> {:error, {:http_status, 503}}
      4 -> {:snooze, 20}
      _ -> :ok
    end
  end
end

defmodule Dev.Workers.Report do
  use PgQueue.Worker, queue: :reports, max_attempts: 2

  @impl true
  def perform(%PgQueue.Job{}) do
    Process.sleep(Enum.random(8_000..25_000))
    :ok
  end
end

defmodule Dev.Workers.Importer do
  use PgQueue.Worker, queue: :default, max_attempts: 3, backoff: [initial: 4, max: 20]

  @impl true
  def perform(%PgQueue.Job{args: %{"rows" => rows}}) when rows > 900,
    do: raise("CSV row too long")

  def perform(%PgQueue.Job{args: %{"rows" => rows}}) when rows < 50, do: {:cancel, :empty_file}
  def perform(%PgQueue.Job{args: %{"format" => "xls"}}), do: {:discard, :unsupported_format}

  def perform(%PgQueue.Job{}) do
    Process.sleep(Enum.random(500..4_000))
    :ok
  end
end

defmodule Dev.Workers.Onboarding do
  use PgQueue.Worker, queue: :wf_onboarding, max_attempts: 3

  @impl true
  def perform(%PgQueue.Job{}) do
    Process.sleep(Enum.random(1_000..6_000))
    :ok
  end
end

defmodule Dev.Seeder do
  # An initial batch of every kind, then a few more jobs every few seconds.
  use GenServer

  def start_link(_), do: GenServer.start_link(__MODULE__, nil)

  @impl true
  def init(nil) do
    PgQueue.Pgmq.create("wf_onboarding")
    for n <- 1..40, do: enqueue(n)
    for n <- 41..55, do: enqueue(n, schedule_in: Enum.random(30..900))
    :timer.send_interval(3_000, :tick)
    {:ok, 56}
  end

  @impl true
  def handle_info(:tick, n) do
    count = Enum.random(1..4)
    for i <- n..(n + count - 1), do: enqueue(i)
    {:noreply, n + count}
  end

  defp enqueue(n, opts \\ []) do
    job =
      case rem(n, 6) do
        0 ->
          Dev.Workers.Mailer.new(%{"to" => "user#{n}@example.com", "template" => "welcome"}, opts)

        1 ->
          Dev.Workers.Webhook.new(
            %{
              "url" => "https://hooks.example.com/#{n}",
              "event" => "order.paid",
              "order_id" => n
            },
            opts
          )

        2 ->
          Dev.Workers.Importer.new(
            %{
              "file" => "upload-#{n}.csv",
              "rows" => Enum.random(10..1_000),
              "format" => Enum.random(["csv", "csv", "xls"])
            },
            opts
          )

        3 ->
          Dev.Workers.Onboarding.new(
            %{"user_id" => n, "step" => Enum.random(["profile", "billing", "invite"])},
            opts
          )

        4 ->
          Dev.Workers.Report.new(%{"account_id" => rem(n, 7), "period" => "2026-11"}, opts)

        5 ->
          Dev.Workers.Mailer.new(
            %{"to" => "ops@example.com", "template" => "digest"},
            Keyword.merge([meta: %{"tenant" => "acme"}], opts)
          )
      end

    PgQueue.insert(job)
  end
end

defmodule Dev.Router do
  use Phoenix.Router
  import PgQueue.Web.Router

  pipeline :browser do
    plug :fetch_session
    plug :protect_from_forgery
  end

  scope "/" do
    pipe_through :browser
    pgqueue_dashboard "/"
  end
end

defmodule Dev.Endpoint do
  use Phoenix.Endpoint, otp_app: :pgqueue_web

  @session_options [store: :cookie, key: "_pgqueue_dev", signing_salt: "pgqueue_dev"]

  socket "/live", Phoenix.LiveView.Socket, websocket: [connect_info: [session: @session_options]]

  plug Plug.Session, @session_options
  plug Dev.Router
end

port = String.to_integer(System.get_env("PORT", "4010"))

Application.put_env(:pgqueue_web, Dev.Endpoint,
  url: [host: "localhost"],
  http: [ip: {127, 0, 0, 1}, port: port],
  adapter: Bandit.PhoenixAdapter,
  server: true,
  check_origin: false,
  secret_key_base: String.duplicate("pgqueue_web_dev_secret_", 4),
  live_view: [signing_salt: "pgqueue_web_dev"]
)

Application.put_env(:pgqueue, PgQueue,
  repo: PgQueue.Web.DevRepo,
  queues: [
    default: 4,
    mailers: 3,
    webhooks: 2,
    reports: [concurrency: 1, job_timeout: :timer.minutes(5)],
    flows: [prefix: "wf_", concurrency: 2]
  ],
  notify: true,
  poll_interval: 1_000,
  prune_max_age: 3_600,
  crontab: [
    {"* * * * *", Dev.Workers.Report, args: %{"account_id" => 0, "period" => "minutely"}},
    {"*/15 * * * *", Dev.Workers.Mailer,
     args: %{"to" => "digest@example.com", "template" => "digest"}},
    {"0 6 * * MON-FRI", Dev.Workers.Importer, args: %{"file" => "nightly.csv", "rows" => 500}}
  ]
)

repo_config = Application.fetch_env!(:pgqueue_web, PgQueue.Web.DevRepo)
_ = Ecto.Adapters.Postgres.storage_up(repo_config)

{:ok, _} =
  Supervisor.start_link([PgQueue.Web.DevRepo], strategy: :one_for_one, name: Dev.RepoSupervisor)

PgQueue.Migration.install_pgmq(PgQueue.Web.DevRepo)
PgQueue.WorkerLog.install(PgQueue.Web.DevRepo)

{:ok, _} =
  Supervisor.start_link(PgQueue.child_specs() ++ [Dev.Endpoint, Dev.Seeder],
    strategy: :one_for_one,
    name: Dev.Supervisor
  )

IO.puts("PgQueue dashboard on http://localhost:#{port}")

# The supervisors are linked to the process running this script: keep it
# alive, or they shut down with it once the script ends.
Process.sleep(:infinity)

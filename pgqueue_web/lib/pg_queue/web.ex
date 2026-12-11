defmodule PgQueue.Web do
  @moduledoc """
  A LiveView dashboard for `PgQueue`, in the spirit of Oban Web.

  It shows the jobs of every queue by state, one job in full (its args,
  meta, timestamps, outcome and the attempts `worker_logs` recorded), the
  queues with their config, nodes and counts, and the crontab. It can run a
  scheduled job now, retry a finished one, cancel or delete jobs one at a
  time or in bulk, and pause or resume a queue where pgqueue supports it.

  ## Installing

  Add the package next to pgqueue. It lives in the pgqueue repository, in
  its `pgqueue_web` directory:

      {:pgqueue_web, git: "https://github.com/saasformula/pgqueue.git", sparse: "pgqueue_web"}

  Mount it in the router, behind the host's own authentication (see
  `PgQueue.Web.Router`):

      import PgQueue.Web.Router

      scope "/admin" do
        pipe_through [:browser, :require_admin]
        pgqueue_dashboard "/jobs"
      end

  It reads pgqueue's own config (`config :pgqueue, PgQueue`), so it needs
  nothing more. A `PgQueue.Web.Resolver` decides who may act and who may
  only look.

  ## What it reads

  pgqueue keeps no jobs table: a job is a pgmq message. `PgQueue.Web.Jobs`
  explains how each message's state is told apart, `PgQueue.Web.Queues`
  where the queue list comes from, and `PgQueue.Web.Crons` the crontab
  page. Every page reloads on the interval picked in its header (5 seconds
  by default, remembered by the browser), counting each queue's jobs with
  one query over its table and its archive.
  """
end

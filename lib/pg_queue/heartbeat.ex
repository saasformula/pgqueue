defmodule PgQueue.Heartbeat do
  @moduledoc false

  # Keeps a running job's claim alive, on a queue with a `heartbeat`: a small
  # process, linked to the job's, that renews the claim every `heartbeat` ms
  # for the queue's `job_timeout` more (`PgQueue.Pgmq.renew/4`). So a claim
  # lasts as long as its job runs, however long that is, and once the job's
  # runner is gone, in a crash or a deploy, it lapses within `job_timeout`
  # and another claimer takes the message.
  #
  # A job that ends before its first beat costs nothing but the process.
  #
  # The link takes the heartbeat down with the job's process, so a job killed
  # mid-run renews nothing more. The heartbeat itself never takes the job
  # down: a renewal that fails, as on a database blip, is logged, and the
  # next beat tries again. One that finds the claim gone (the message was
  # deleted or claimed again, or the queue dropped) is the last: there is
  # nothing left to renew.
  #
  # The job's process stops it before applying the job's outcome, and waits
  # for its reply, so no renewal lands after the outcome: a retry's backoff or
  # a snooze is never pushed back by a late beat.

  require Logger

  alias PgQueue.Job
  alias PgQueue.Pgmq

  @doc false
  # Runs `fun` while `job`'s claim is renewed every `opts[:heartbeat]` ms for
  # `opts[:claim]` seconds more, and stops the renewals before returning.
  # Without a `:heartbeat`, just runs `fun`.
  @spec around(Pgmq.queue(), Job.t(), keyword(), (-> result)) :: result when result: term()
  def around(queue, %Job{} = job, opts, fun) do
    case Keyword.get(opts, :heartbeat) do
      nil ->
        fun.()

      interval ->
        pid = start(queue, job, interval, Keyword.fetch!(opts, :claim))

        try do
          fun.()
        after
          stop(pid)
        end
    end
  end

  # A Task, so it carries `$callers`: in tests the SQL sandbox lets it use
  # the connection its job uses.
  defp start(queue, job, interval, claim_seconds) do
    claim = %{
      queue: queue,
      msg_id: job.id,
      claim_seconds: claim_seconds,
      opts:
        Enum.reject([enqueued_at: job.enqueued_at, read_ct: job.attempt], &is_nil(elem(&1, 1)))
    }

    {:ok, pid} = Task.start_link(fn -> beat(claim, interval) end)
    pid
  end

  # A renewal under way when the stop comes finishes first, so once the reply
  # is in, nothing more reaches the message.
  defp stop(pid) do
    Process.unlink(pid)
    ref = Process.monitor(pid)
    send(pid, {:stop, self(), ref})

    receive do
      {^ref, :stopped} -> Process.demonitor(ref, [:flush])
      {:DOWN, ^ref, :process, ^pid, _reason} -> :ok
    end

    # Unlinked once it may have exited already: a job that traps exits keeps
    # no {:EXIT, ...} from it in its mailbox.
    receive do
      {:EXIT, ^pid, _reason} -> :ok
    after
      0 -> :ok
    end
  end

  defp beat(claim, interval) do
    receive do
      {:stop, from, ref} -> send(from, {ref, :stopped})
    after
      interval -> beat(claim, if(renew(claim) == :gone, do: :infinity, else: interval))
    end
  end

  defp renew(%{queue: queue, msg_id: msg_id} = claim) do
    if Pgmq.renew(queue, msg_id, claim.claim_seconds, claim.opts), do: :renewed, else: :gone
  rescue
    error -> failed(queue, msg_id, Exception.message(error))
  catch
    :exit, reason -> failed(queue, msg_id, inspect(reason))
  end

  defp failed(queue, msg_id, why) do
    Logger.warning("PgQueue: could not renew the claim of msg_id=#{msg_id} on #{queue}: #{why}")
    :failed
  end
end

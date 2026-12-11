defmodule PgQueue.Web.JobsTest do
  use PgQueue.Web.DataCase

  alias PgQueue.Web.Jobs

  @queue "web_default"

  describe "states" do
    test "a waiting job is available or scheduled, a claimed one executing" do
      running = enqueue(%{"n" => 1})
      claim()
      available = enqueue(%{"n" => 2})
      scheduled = enqueue(%{"n" => 3}, schedule_in: 600)

      assert ids("available") == [available.id]
      assert ids("scheduled") == [scheduled.id]
      assert ids("executing") == [running.id]
      assert ids("retryable") == []
    end

    test "a claim that failed is retryable, and one that snoozed scheduled, until the next claim" do
      job = enqueue()
      first = claim()
      log(first, "error")
      Pgmq.set_vt(@queue, job.id, 600)

      assert ids("retryable") == [job.id]
      assert ids("executing") == []

      # Its backoff over and claimed again: the failure belongs to the earlier claim.
      Pgmq.set_vt(@queue, job.id, 0)
      second = claim()
      assert second.read_ct == 2
      assert ids("executing") == [job.id]
      assert ids("retryable") == []

      # It snoozes: the claim's read_ct is given back, and it waits as scheduled.
      log(second, "snooze")
      Pgmq.snooze(@queue, job.id, 600)
      assert ids("scheduled") == [job.id]
      assert ids("executing") == []
    end

    test "finished jobs are listed by the outcome they were archived with" do
      completed = enqueue()
      cancelled = enqueue(%{"result" => "cancel"})
      discarded = enqueue(%{"result" => "error"}, max_attempts: 1)

      PgQueue.drain_queue(@queue)

      assert ids("completed") == [completed.id]
      assert ids("cancelled") == [cancelled.id]
      assert ids("discarded") == [discarded.id]

      [job] = Jobs.list("discarded", nil)
      assert job.outcome["reason"] =~ "boom"
      assert job.attempt == 1
      assert %DateTime{} = job.finished_at
      assert job.scheduled_at == nil
      assert job.worker == "PgQueue.Web.TestWorker"
    end

    test "the outcome is read under the key pgqueue stamps it with" do
      job = enqueue()
      claim()
      Pgmq.archive(@queue, job.id, "completed")

      %{rows: [[keys]]} =
        TestRepo.query!(
          "SELECT array_agg(k) FROM pgmq.a_web_default, jsonb_object_keys(message) k"
        )

      assert "__pgqueue_status" in keys
      assert "__pgqueue_meta" in keys
    end

    test "every queue is listed, a queue created at runtime too, or only the one asked for" do
      default = enqueue()
      fifo = enqueue(%{}, queue: :web_fifo)
      Pgmq.create("wf_flow_1")
      runtime = enqueue(%{}, queue: "wf_flow_1")

      assert Enum.sort(ids("available")) == Enum.sort([default.id, fifo.id, runtime.id])
      assert ids("available", "web_fifo") == [fifo.id]
      assert ids("available", "wf_flow_1") == [runtime.id]
      assert ids("available", "no_such_queue") == []
    end

    test "waiting jobs come in the order they run, finished ones most recent first" do
      later = enqueue(%{}, schedule_in: 900)
      sooner = enqueue(%{}, schedule_in: 300)
      assert ids("scheduled") == [sooner.id, later.id]

      first = enqueue()
      second = enqueue()
      PgQueue.drain_queue(@queue)
      assert ids("completed") == [second.id, first.id]
    end

    test "a limit caps the list" do
      for n <- 1..5, do: enqueue(%{"n" => n})
      assert length(Jobs.list("available", nil, "", 3)) == 3
    end
  end

  describe "counts/1" do
    test "counts every state per queue, and totals/1 sums them" do
      enqueue()
      claim()
      enqueue()
      enqueue(%{}, schedule_in: 600)
      enqueue(%{}, queue: :web_fifo)
      done = enqueue(%{}, queue: :web_fifo)
      PgQueue.drain_queue(:web_fifo)

      counts = Jobs.counts()

      assert %{"available" => 1, "scheduled" => 1, "executing" => 1, "completed" => 0} =
               counts["web_default"]

      assert %{"available" => 0, "completed" => 2} = counts["web_fifo"]
      assert Map.keys(counts["web_fifo"]) |> Enum.sort() == Enum.sort(Jobs.states())
      assert done.id in ids("completed", "web_fifo")

      assert %{"available" => 1, "executing" => 1, "completed" => 2, "discarded" => 0} =
               Jobs.totals(counts)
    end

    test "no queues, no counts" do
      assert Jobs.counts([]) == %{}
    end
  end

  describe "search" do
    test "by worker, id, args or meta field, queue and free text" do
      a = enqueue(%{"user_id" => 42, "note" => "needle in here"}, meta: %{"tenant" => "acme"})
      b = enqueue(%{"user_id" => 7, "note" => "100% sure"})
      c = enqueue(%{"user_id" => 42}, queue: :web_fifo)

      assert Enum.sort(ids("available", nil, "worker:TestWorker")) ==
               Enum.sort([a.id, b.id, c.id])

      assert ids("available", nil, "worker:Nope") == []
      assert ids("available", nil, "id:#{b.id}") == [b.id]
      assert Enum.sort(ids("available", nil, "args.user_id:42")) == Enum.sort([a.id, c.id])
      assert ids("available", nil, "args.user_id:42 queue:web_fifo") == [c.id]
      assert ids("available", nil, "meta.tenant:acme") == [a.id]
      assert ids("available", nil, "NEEDLE") == [a.id]
      # LIKE's wildcards are taken literally.
      assert ids("available", nil, "100%") == [b.id]
      assert ids("available", nil, "10_%") == []
    end

    test "parse_search/1 reads qualifiers and keeps the rest as text" do
      assert %{
               worker: ["Mailer"],
               queue: "mail",
               ids: [3],
               fields: [{["args", "a", "b"], "1"}],
               text: ["hello"]
             } =
               Jobs.parse_search("worker:Mailer queue:mail id:3 args.a.b:1 hello")

      assert %{ids: [], text: ["id:x"]} = Jobs.parse_search("id:x")
      assert %{text: []} = Jobs.parse_search(nil)
    end
  end

  describe "get/2 and attempts/1" do
    test "finds a job waiting, running or archived" do
      job = enqueue(%{"k" => "v"}, meta: %{"m" => 1})

      assert %{state: "available", args: %{"k" => "v"}, meta: %{"m" => 1}, max_attempts: 3} =
               Jobs.get(@queue, job.id)

      claim()

      assert %{state: "executing", attempt: 1, attempted_at: %DateTime{}} =
               Jobs.get(@queue, job.id)

      Pgmq.archive(@queue, job.id, "cancelled", %{"reason" => "nope"})
      assert %{state: "cancelled", outcome: %{"reason" => "nope"}} = Jobs.get(@queue, job.id)
    end

    test "nil for a job or queue that is not there" do
      assert Jobs.get(@queue, 999_999) == nil
      assert Jobs.get("no_such_queue", 1) == nil
    end

    test "a message archived without an outcome is in state archived" do
      job = enqueue()
      TestRepo.query!("SELECT pgmq.archive('web_default', $1::bigint)", [job.id])

      assert %{state: "archived"} = archived = Jobs.get(@queue, job.id)
      assert Jobs.archived?("archived")
      assert Jobs.actions("archived") == [:retry, :delete]
      assert :ok = Jobs.apply_action(:delete, archived)
    end

    test "attempts/1 lists the outcomes worker_logs recorded for the job" do
      job = enqueue()
      first = claim()
      log(first, "error")
      Pgmq.set_vt(@queue, job.id, 0)
      log(claim(), "snooze")

      assert [
               %{attempt: 1, result_kind: "error", error_kind: "boom"},
               %{attempt: 2, result_kind: "snooze", error_kind: nil}
             ] = Jobs.attempts(Jobs.get(@queue, job.id))
    end
  end

  describe "apply_action/2" do
    test "run_now makes a scheduled or retryable job available" do
      scheduled = enqueue(%{}, schedule_in: 600)
      assert :ok = Jobs.apply_action(:run_now, Jobs.get(@queue, scheduled.id))
      assert ids("available") == [scheduled.id]

      claim()
      log(%{msg_id: scheduled.id, read_ct: 1}, "error")
      Pgmq.set_vt(@queue, scheduled.id, 600)
      retryable = Jobs.get(@queue, scheduled.id)
      assert retryable.state == "retryable"
      assert :ok = Jobs.apply_action(:run_now, retryable)
      assert ids("available") == [scheduled.id]
    end

    test "an action that does not apply to the job's state is refused" do
      job = enqueue()
      claim()
      assert {:error, :not_allowed} = Jobs.apply_action(:run_now, Jobs.get(@queue, job.id))
      assert {:error, :not_allowed} = Jobs.apply_action(:retry, Jobs.get(@queue, job.id))
    end

    test "a job that moved on since it was read is left alone" do
      job = enqueue(%{}, schedule_in: 600)
      stale = Jobs.get(@queue, job.id)

      # Woken and claimed meanwhile: it runs now, so run_now must not make it visible.
      Pgmq.set_vt(@queue, job.id, 0)
      claim()
      assert {:error, :changed} = Jobs.apply_action(:run_now, stale)
      assert ids("executing") == [job.id]

      Pgmq.archive(@queue, job.id, "completed")
      assert {:error, :changed} = Jobs.apply_action(:cancel, stale)
      assert {:error, :changed} = Jobs.apply_action(:delete, stale)
      assert ids("completed") == [job.id]
    end

    test "a message enqueued at another time with the same id is left alone" do
      job = Jobs.get(@queue, enqueue().id)
      other = %{job | enqueued_at: DateTime.add(job.enqueued_at, -60)}

      assert {:error, :changed} = Jobs.apply_action(:cancel, other)
      assert {:error, :changed} = Jobs.apply_action(:delete, other)
      assert ids("available") == [job.id]
    end

    test "cancel archives a job that has not finished as cancelled" do
      waiting = enqueue()
      running = enqueue()
      claim()

      for id <- [waiting.id, running.id] do
        assert :ok = Jobs.apply_action(:cancel, Jobs.get(@queue, id))
      end

      assert Enum.sort(ids("cancelled")) == Enum.sort([waiting.id, running.id])

      assert %{outcome: %{"reason" => "cancelled from the dashboard"}} =
               Jobs.get(@queue, running.id)
    end

    test "delete removes a job from its queue or its archive" do
      waiting = enqueue()
      done = enqueue()
      claim()
      Pgmq.archive(@queue, waiting.id, "completed")

      assert :ok = Jobs.apply_action(:delete, Jobs.get(@queue, done.id))
      assert :ok = Jobs.apply_action(:delete, Jobs.get(@queue, waiting.id))
      assert Jobs.get(@queue, done.id) == nil
      assert Jobs.get(@queue, waiting.id) == nil
    end

    test "retry puts a discarded job back with one more attempt" do
      job = enqueue(%{"result" => "error"}, max_attempts: 1)
      PgQueue.drain_queue(@queue)
      discarded = Jobs.get(@queue, job.id)
      assert discarded.state == "discarded"

      assert :ok = Jobs.apply_action(:retry, discarded)
      assert [retried] = Jobs.list("available", @queue)
      assert retried.attempt == 1
      assert retried.max_attempts == 2
      assert retried.outcome == %{}
      assert ids("discarded") == []

      # One more attempt, and it fails for good again.
      PgQueue.drain_queue(@queue)
      assert [%{attempt: 2}] = Jobs.list("discarded", @queue)
    end

    test "retry runs a completed job again without touching its attempts" do
      job = enqueue()
      PgQueue.drain_queue(@queue)

      assert :ok = Jobs.apply_action(:retry, Jobs.get(@queue, job.id))
      assert [%{attempt: 1, max_attempts: 3, args: %{}}] = Jobs.list("available", @queue)
    end
  end
end

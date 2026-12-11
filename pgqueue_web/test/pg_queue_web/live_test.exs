defmodule PgQueue.Web.LiveTest do
  use PgQueue.Web.ConnCase

  alias PgQueue.Web.Assets
  alias PgQueue.Web.Jobs

  describe "jobs" do
    test "lists the jobs of a state with counts per state and queue", %{conn: conn} do
      running = enqueue(%{"user_id" => 42})
      claim()
      waiting = enqueue(%{"user_id" => 7})

      {:ok, view, html} = live(conn, "/pgqueue")

      # Executing by default, like Oban Web.
      assert html =~ "Executing"
      assert has_element?(view, "#job-web_default-#{running.id}")
      refute has_element?(view, "#job-web_default-#{waiting.id}")

      view |> element(".pq-side-list a", "Available") |> render_click()
      assert_patch(view, "/pgqueue/?state=available")
      assert has_element?(view, "#job-web_default-#{waiting.id}", ~s("user_id":7))
      refute has_element?(view, "#job-web_default-#{running.id}")

      view |> element(".pq-queue-list a", "web_fifo") |> render_click()
      assert_patch(view, "/pgqueue/?state=available&queue=web_fifo")
      assert render(view) =~ "No available jobs"
    end

    test "searches by the box, reflected in the URL", %{conn: conn} do
      a = enqueue(%{"user_id" => 42})
      b = enqueue(%{"user_id" => 7})

      {:ok, view, _html} = live(conn, "/pgqueue?state=available")
      view |> element("#pq-search") |> render_change(%{"search" => "args.user_id:42"})

      assert_patch(view, "/pgqueue/?state=available&search=args.user_id%3A42")
      assert has_element?(view, "#job-web_default-#{a.id}")
      refute has_element?(view, "#job-web_default-#{b.id}")
    end

    test "shows more on demand", %{conn: conn} do
      for n <- 1..25, do: enqueue(%{"n" => n})

      {:ok, view, _html} = live(conn, "/pgqueue?state=available")
      assert render(view) =~ "Showing 20 of 25"

      view |> element("button", "Show more") |> render_click()
      assert_patch(view, "/pgqueue/?state=available&limit=40")
      assert render(view) =~ "Showing 25 of 25"
    end

    test "acts on the selected jobs in bulk", %{conn: conn} do
      a = enqueue()
      b = enqueue()
      c = enqueue()

      {:ok, view, _html} = live(conn, "/pgqueue?state=available")
      view |> element("#job-web_default-#{a.id} .pq-check") |> render_click()
      view |> element("#job-web_default-#{b.id} .pq-check") |> render_click()
      assert render(view) =~ "2 selected"

      html = view |> element(".pq-bulk button", "Cancel") |> render_click()

      assert html =~ "Cancelled 2 jobs."
      assert Enum.sort(ids("cancelled")) == Enum.sort([a.id, b.id])
      assert ids("available") == [c.id]
      refute has_element?(view, ".pq-bulk")
    end

    test "selects every listed job at once", %{conn: conn} do
      enqueue()
      enqueue()

      {:ok, view, _html} = live(conn, "/pgqueue?state=available")
      view |> element("th .pq-check") |> render_click()
      assert render(view) =~ "2 selected"

      view |> element(".pq-bulk button", "Delete") |> render_click()
      assert ids("available") == []
    end

    test "reloads on each refresh tick", %{conn: conn} do
      {:ok, view, _html} = live(conn, "/pgqueue?state=available")
      job = enqueue()
      refute has_element?(view, "#job-web_default-#{job.id}")

      send(view.pid, :pgqueue_tick)
      assert has_element?(view, "#job-web_default-#{job.id}")
    end

    test "the refresh interval is picked in the header and remembered by the browser", %{
      conn: conn
    } do
      {:ok, view, _html} = live(conn, "/pgqueue")
      view |> element("#pq-refresh") |> render_change(%{"refresh" => "off"})

      assert_push_event(view, "pgqueue:store", %{refresh: "off"})
      assert has_element?(view, ".pq-live-dot.off")
      assert has_element?(view, ~s(option[value="off"][selected]))
    end
  end

  describe "a job" do
    test "shows its details, outcome and attempts", %{conn: conn} do
      job =
        enqueue(%{"result" => "error", "user_id" => 42},
          max_attempts: 1,
          meta: %{"trace" => "t-1"}
        )

      PgQueue.drain_queue(:web_default)

      {:ok, view, html} = live(conn, "/pgqueue/jobs/web_default/#{job.id}")

      assert html =~ "PgQueue.Web.TestWorker"
      assert has_element?(view, ".pq-badge.state-discarded")
      assert html =~ ":boom"
      assert html =~ "&quot;user_id&quot;: 42"
      assert html =~ "t-1"
      assert has_element?(view, "button", "Retry")
      refute has_element?(view, "button", "Cancel")
    end

    test "runs a scheduled job now", %{conn: conn} do
      job = enqueue(%{}, schedule_in: 600)

      {:ok, view, _html} = live(conn, "/pgqueue/jobs/web_default/#{job.id}")
      assert has_element?(view, ".pq-badge.state-scheduled")

      html = view |> element(".pq-detail-head button", "Run now") |> render_click()
      assert html =~ "Ran now 1 job."
      assert has_element?(view, ".pq-badge.state-available")
    end

    test "deleting it goes back to the list", %{conn: conn} do
      job = enqueue()

      {:ok, view, _html} = live(conn, "/pgqueue/jobs/web_default/#{job.id}")
      view |> element(".pq-detail-head button", "Delete") |> render_click()

      assert_redirect(view, "/pgqueue/?state=available&queue=web_default")
      assert Jobs.get("web_default", job.id) == nil
    end

    test "a job that is gone says so", %{conn: conn} do
      {:ok, _view, html} = live(conn, "/pgqueue/jobs/web_default/424242")
      assert html =~ "Job not found"

      {:ok, _view, html} = live(conn, "/pgqueue/jobs/web_default/not-an-id")
      assert html =~ "Job not found"
    end
  end

  describe "queues and cron" do
    test "the queues page lists every queue with its counts", %{conn: conn} do
      Pgmq.create("wf_flow_1")
      enqueue()

      {:ok, view, html} = live(conn, "/pgqueue/queues")

      assert has_element?(view, "#queue-web_default", "configured")
      assert has_element?(view, "#queue-web_fifo", "fifo")
      assert has_element?(view, "#queue-wf_flow_1", "discovered")
      assert html =~ "not running"

      view |> element("#queue-web_default a", "web_default") |> render_click()
      assert_redirect(view, "/pgqueue/?queue=web_default")
    end

    test "the cron page lists the crontab", %{conn: conn} do
      {:ok, _view, html} = live(conn, "/pgqueue/cron")

      assert html =~ "*/5 * * * *"
      assert html =~ "0 3 * * *"
      assert html =~ "web_fifo"
      assert html =~ "read in Etc/UTC"
    end
  end

  describe "access" do
    test "a read-only user sees no actions and cannot act", %{conn: conn} do
      job = enqueue()
      conn = init_test_session(conn, %{"role" => "viewer"})

      {:ok, view, html} = live(conn, "/admin/jobs?state=available")
      assert html =~ "Read only"
      assert has_element?(view, "#job-web_default-#{job.id}")
      refute has_element?(view, ".pq-check")

      assert render_click(view, "bulk", %{"action" => "cancel"}) =~ "read only for you"

      {:ok, view, html} = live(conn, "/admin/jobs/jobs/web_default/#{job.id}")
      refute html =~ "Cancel"
      render_click(view, "act", %{"action" => "delete"})
      assert Jobs.get("web_default", job.id)
    end

    test "a forbidden user is redirected", %{conn: conn} do
      assert {:error, {:redirect, %{to: "/login"}}} = live(conn, "/admin/jobs")
    end

    test "the resolver sets the first refresh interval", %{conn: conn} do
      conn = init_test_session(conn, %{"role" => "admin"})
      {:ok, view, _html} = live(conn, "/admin/jobs")
      assert has_element?(view, ~s(option[value="off"][selected]))
    end

    test "links stay under the path the dashboard is mounted at", %{conn: conn} do
      conn = init_test_session(conn, %{"role" => "admin"})
      {:ok, _view, html} = live(conn, "/admin/jobs")

      assert html =~ ~s(href="/admin/jobs/queues")
      assert html =~ ~s(href="/admin/jobs/css-#{Assets.current_hash(:css)}")
    end
  end

  describe "assets" do
    test "serves the stylesheet and the script, cacheable", %{conn: conn} do
      conn = get(conn, "/pgqueue/css-#{Assets.current_hash(:css)}")
      assert response_content_type(conn, :css) =~ "text/css"

      assert Plug.Conn.get_resp_header(conn, "cache-control") == [
               "public, max-age=31536000, immutable"
             ]

      assert conn.resp_body =~ "--pq-accent"

      conn = get(build_conn(), "/pgqueue/js-#{Assets.current_hash(:js)}")
      assert response(conn, 200) =~ "LiveSocket"
      assert conn.resp_body =~ "pgqueue:store"
    end
  end
end

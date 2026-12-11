// PgQueue dashboard client. Served after the Phoenix and LiveView clients
// (see PgQueue.Web.Assets), which define the `Phoenix` and `LiveView` globals.
(() => {
  const meta = (name) => {
    const el = document.querySelector(`meta[name='${name}']`);
    return el && el.getAttribute("content");
  };

  const store = {
    get: (key) => {
      try { return window.localStorage.getItem(`pgqueue:${key}`); } catch (_e) { return null; }
    },
    set: (key, value) => {
      try { window.localStorage.setItem(`pgqueue:${key}`, value); } catch (_e) { /* private mode */ }
    },
  };

  // `data-confirm` on any clickable: ask first, and swallow the click (before
  // LiveView, which listens on window, sees it) when the answer is no.
  document.addEventListener(
    "click",
    (event) => {
      const el = event.target.closest && event.target.closest("[data-confirm]");
      if (el && !window.confirm(el.getAttribute("data-confirm"))) {
        event.preventDefault();
        event.stopImmediatePropagation();
      }
    },
    true
  );

  // The server asks the browser to remember a setting (the refresh interval).
  window.addEventListener("phx:pgqueue:store", (event) => {
    Object.entries(event.detail || {}).forEach(([key, value]) => store.set(key, String(value)));
  });

  const Hooks = {
    // Copies the element's `data-copy` text, flashing "Copied".
    Copy: {
      mounted() {
        this.el.addEventListener("click", () => {
          const text = this.el.getAttribute("data-copy") || "";
          if (navigator.clipboard) {
            navigator.clipboard.writeText(text).then(() => {
              const label = this.el.textContent;
              this.el.textContent = "Copied";
              setTimeout(() => { this.el.textContent = label; }, 1200);
            });
          }
        });
      },
    },
  };

  const liveSocket = new LiveView.LiveSocket(meta("pgqueue-socket-path"), Phoenix.Socket, {
    transport: meta("pgqueue-transport") === "longpoll" ? Phoenix.LongPoll : undefined,
    // A function, so every join (live navigation included) sends what is
    // stored now.
    params: () => ({ _csrf_token: meta("csrf-token"), refresh: store.get("refresh") }),
    hooks: Hooks,
  });

  liveSocket.connect();
  window.pgqueueLiveSocket = liveSocket;
})();

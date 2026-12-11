defmodule PgQueue.Web.Layouts do
  @moduledoc false
  # The dashboard's root layout: its own document, styles and script, so it
  # renders the same inside any host.

  use Phoenix.Component

  alias PgQueue.Web.Assets

  def root(assigns) do
    ~H"""
    <!DOCTYPE html>
    <html lang="en">
      <head>
        <meta charset="utf-8" />
        <meta name="viewport" content="width=device-width, initial-scale=1" />
        <meta name="csrf-token" content={Plug.CSRFProtection.get_csrf_token()} />
        <meta name="pgqueue-socket-path" content={@socket_path} />
        <meta name="pgqueue-transport" content={@transport} />
        <.live_title default="Jobs" suffix=" · PgQueue">{assigns[:page_title]}</.live_title>
        <link rel="stylesheet" href={"#{@prefix}/css-#{Assets.current_hash(:css)}"} />
        <script defer src={"#{@prefix}/js-#{Assets.current_hash(:js)}"}>
        </script>
      </head>
      <body class="pq">
        {@inner_content}
      </body>
    </html>
    """
  end
end

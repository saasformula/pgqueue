defmodule PgQueue.Web.Assets do
  @moduledoc false
  # Serves the dashboard's stylesheet and script, so it needs nothing from
  # the host's asset pipeline. Both are read at compile time: the script is
  # the Phoenix and LiveView clients this is compiled against (so they match
  # the server's versions) plus priv/static/app.js. Their paths carry a hash
  # of the content, so browsers may cache them for good.

  import Plug.Conn

  @static Path.expand("../../../priv/static", __DIR__)
  @phoenix_js Application.app_dir(:phoenix, "priv/static/phoenix.min.js")
  @live_view_js Application.app_dir(:phoenix_live_view, "priv/static/phoenix_live_view.min.js")

  for path <- [
        Path.join(@static, "app.css"),
        Path.join(@static, "app.js"),
        @phoenix_js,
        @live_view_js
      ] do
    @external_resource path
  end

  @css File.read!(Path.join(@static, "app.css"))
  @js Enum.map_join(
        [@phoenix_js, @live_view_js, Path.join(@static, "app.js")],
        "\n;\n",
        &File.read!/1
      )

  @hashes %{
    css: Base.encode16(:crypto.hash(:md5, @css), case: :lower),
    js: Base.encode16(:crypto.hash(:md5, @js), case: :lower)
  }

  def init(asset) when asset in [:css, :js], do: asset

  def call(conn, asset) do
    {body, content_type} = contents(asset)

    conn
    |> put_resp_header("content-type", content_type)
    |> put_resp_header("cache-control", "public, max-age=31536000, immutable")
    |> put_private(:plug_skip_csrf_protection, true)
    |> send_resp(200, body)
    |> halt()
  end

  defp contents(:css), do: {@css, "text/css"}
  defp contents(:js), do: {@js, "text/javascript"}

  @doc "The content hash in `asset`'s path."
  def current_hash(asset), do: Map.fetch!(@hashes, asset)
end

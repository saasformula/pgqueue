import Config

# pgqueue_web is a library: as a dependency only the host's config counts and
# this file is never read. It configures the package's own test suite and its
# dev server (dev.exs).
config :phoenix, :json_library, Jason

if config_env() in [:dev, :test] do
  import_config "#{config_env()}.exs"
end

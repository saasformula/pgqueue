import Config

# pgqueue is a pure library: when it is a dependency, only the host app's
# config counts and this file is never read. It exists so the library's own
# test suite is runnable standalone (see config/test.exs).
if config_env() == :test do
  import_config "test.exs"
end

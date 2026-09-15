# Tests

These tests use the `Test::Nginx` harness from the official `nginx-tests`
repository. They are integration tests: nginx is started with temporary
configuration, real HTTP/Stream traffic is sent, and the generated sinks are
checked after the worker window flushes.

Set the following environment variables when running from a checkout of
`nginx-tests`:

- `NGINX_TESTS` points to the `nginx-tests` checkout (or set `PERL5LIB` to its
  `lib` directory).
- `TEST_NGINX_BINARY` points to the nginx binary under test.
- `NGX_STAT_TEST_MODULE` and `NGX_STAT_TEST_STREAM_MODULE` point to the built
  dynamic module files.
- `NGX_STAT_CONDITION=1` enables the conditional test when the condition
  module is present in the nginx build.

Examples:

```sh
NGINX_TESTS=/path/to/nginx-tests \
TEST_NGINX_BINARY=/path/to/nginx/objs/nginx \
NGX_STAT_TEST_MODULE=/path/to/ngx_http_stat_module.so \
NGX_STAT_TEST_STREAM_MODULE=/path/to/ngx_stream_stat_module.so \
prove -v t/stat.t t/stat_config.t
```

The normal build suite also includes the detailed aggregation and worker-exit
tests:

```sh
prove -v t/stat.t t/stat_config.t t/stat_semantics.t t/stat_exit.t
```

`stat_semantics.t` covers group-key collision safety, empty group values,
metric parsing, sink/stat deduplication, output order, fixed timezones, large
records, and HTTP/Stream parity. `stat_exit.t` verifies partial-window flushes
on graceful worker exit. `stat.t` also verifies standard HTTP location and
Stream server inheritance for `stat_log` sink arrays.

Run the condition integration test separately with the condition-enabled nginx
binary:

```sh
NGX_STAT_CONDITION=1 prove -v t/stat_condition.t
```

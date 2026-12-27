# ngx_stat_module

`ngx_stat_module` collects configurable fields for HTTP requests and Stream
sessions, aggregates metric values per group, and writes one record per bucket
at the end of each worker-local time window.

The module has no shared memory or inter-worker locks. A runtime is created on
the first request that executes a `stat_log` sink for a statistic. All sinks
that name the same statistic share that runtime and its buckets.

## Configuration

Schema directives are valid only in the `http` or `stream` main context:

```nginx
stat_time_field traffic from
    "format=%d/%b/%Y:%H:%M:%S %z"
    timezone=local
    quote=on
    type=start;

stat_time_field traffic to
    "format=%d/%b/%Y:%H:%M:%S %z"
    timezone=local
    quote=on
    type=end;

stat_time_field traffic interval type=interval;
stat_group_field traffic host $host quote=on;
stat_group_field traffic status $status;
stat_metric_field traffic request_bytes $request_length;
stat_metric_field traffic response_bytes $bytes_sent;
```

`stat_time_field` supports `type=start`, `type=end`, and `type=interval`.
Start and end fields use `strftime()` with a default format of
`%d/%b/%Y:%H:%M:%S %z`; `timezone` accepts `local`, `gmt`, or `gmt+HHMM` /
`gmt-HHMM`. An interval field is an integer number of seconds and accepts no
format, timezone, or quote option. Each time type can be defined once per
statistic.

`stat_group_field` evaluates its value as an HTTP or Stream complex value and
uses the resulting string as part of the bucket key. Empty values are valid.
The key uses length-prefixed values and an nginx red-black tree index; equal
hashes are always followed by a full key comparison.
`quote=on` affects only default text output. `stat_metric_field` evaluates a
complex value and adds a strict signed 64-bit integer when the value is valid;
invalid values leave that metric unchanged while preserving the bucket.
Field names are unique across all three field types in one statistic.

The worker window (`stat_interval`) must be positive and fit in a signed
`ngx_int_t` after conversion to milliseconds. The default is `60s`.

```nginx
stat_interval 60s;
```

In the HTTP or Stream main context, `stat_max_buckets 10000;` limits each
statistic to 10,000 distinct groups per worker per window. The default of
`0` allows unlimited groups. At the limit, existing groups keep accumulating.
The worker ignores new groups and logs one warning per statistic per window.

Each statistic writes once per distinct output path and format per window.

`stat_log` is the request admission and output sink. It is valid in `http`,
`server`, and `location` contexts for HTTP, and in `stream` and `server`
contexts for Stream:

```nginx
stat_log logs/traffic.log traffic;
stat_log logs/traffic.json traffic format=json;
```

It follows the standard nginx array-directive inheritance model. A child
context inherits the parent sink list when it defines no `stat_log`; once the
child defines one, its list replaces the inherited list.

With `ngx_expr_module`, a child list replaces its parent for a request or
session only if it contains an unconditional entry or an entry whose `when`
condition matches. Otherwise, the nearest parent level with matching entries
is used. All matching sinks on the selected level are processed in order;
sink lists from different levels are not combined. The current expression
definitions are used when evaluating inherited entries.

The default format writes one space-separated record with time fields first,
then group fields, then metrics. JSON Lines uses the same order and configured
field names. JSON strings use standard JSON escaping; default text strings use
nginx log escaping (`\\xXX`) and honor `quote=on`.

`stat_log off;` is a request-level control-flow entry. When its condition
matches, subsequent `stat_log` entries at that effective configuration level
are skipped. Earlier sinks remain active, and the control applies to every
later statistic name.

A matching `off` prevents parent fallback. Invalid metric values or output
errors do not select a parent list either. `off` affects admission of the
current request or session; it does not clear data already accumulated in
the current window.

With `ngx_expr_module`, `stat_log` can also be placed in a `when` block.
Only sinks whose condition matches the current request become active for the
current window. A request that matches several sinks for one statistic updates
that statistic once.

## Building

Build against an nginx source tree as a dynamic module:

```sh
./configure --with-compat --add-dynamic-module=/path/to/ngx_stat_module
make modules
```

Use `--with-stream` when the Stream module is needed, then load the generated
`.so` files with `load_module`.

## Tests

The tests use the official `nginx-tests` Test::Nginx framework. Set
`TEST_NGINX_BINARY` to an nginx binary and `NGX_STAT_TEST_MODULE` /
`NGX_STAT_TEST_STREAM_MODULE` to the module paths. Run, for example:

```sh
NGINX_TESTS=/path/to/nginx-tests prove -v t/stat.t \
    t/stat_config.t t/stat_semantics.t t/stat_exit.t
```

Set `NGX_STAT_CONDITION=1` and use an nginx build with the condition module to
run `t/stat_condition.t`.

# Author

Hanada im@hanada.info

# License

This Nginx module is licensed under [BSD 2-Clause License](LICENSE).

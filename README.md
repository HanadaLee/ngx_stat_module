# ngx_stat_module

Monitor the incoming and outgoing traffic metrics in realtime for `NGINX`.

**Now stat module supports both `HTTP` and `STREAM` subsystems**

A realtime traffic and status code monitor solution for NGINX,
which needs less memory and cpu than other realtime log analyzing solutions.
Useful for traffic stat based on NGINX config logic (by location / server / user-defined-variables).

[![FOSSA Status](https://app.fossa.io/api/projects/git%2Bgithub.com%2FLax%2Fngx_stat_module.svg?type=shield)](https://app.fossa.io/projects/git%2Bgithub.com%2FLax%2Fngx_stat_module?ref=badge_shield)
[![Financial Contributors on Open Collective](https://opencollective.com/traffic-acctiong-nginx-module/all/badge.svg?label=financial+contributors)](https://opencollective.com/traffic-acctiong-nginx-module) 

## Why?

Realtime log analysis solutions,
which requires multiple machines for storage and analysis,
are too heavy for application monitoring.

An cost-effective solution is in need to monitor the traffic metrics/status of application requests.
This solution should be accurate, sensitive, robust, light weight enough, and not affected by traffic peaks.

## How it works?

This module keeps a list of **metrics** identified by `stat_id` in its context.

When a new **request** hits the server, the module will try to find its `stat_id`, calculate statistics, and **aggregate** them into the corresponding metrics by `stat_id`.

For each time period (defined by `interval`), a timer event is triggered, those metrics are rotated and exported to log files or sent to remote log servers.


---

# Quickstart

Download pre-build binaries from [Releases](https://github.com/Lax/ngx_stat_module/releases),
place them into `./modules` sub-directory of `nginx`.

Add following lines at the beginning of `nginx.conf`:

```
load_module modules/ngx_http_stat_module.so;
```

Reload nginx config with `nginx -s reload`. *Done!*

*Alternatively, you can install this module manually with the Nginx source, see the [installation instructions](#Installation)*

---

## Dashboard

**Dashboard - Visualize with Grafana**
![stat Dashboard](http://lax.github.io/ngx_stat_module/images/stat-dashboard.png)

---

# Configuration

Edit your nginx.conf.

Example:

```nginx
http{
    # turn on stat function
    stat  on;
    stat_log  logs/http-stat.log;
    ...
    server {
        server_name example.com;

        stat_id  $http_host;  # set stat_id string by variable

        location / {
            stat_id  stat_id_str;  # set stat_id string by location

            ...
        }

        location /api {
            stat_id  API_PC;   # for pc

            if ($http_user_agent ~* '(Android|webOS|iPhone|iPod|BlackBerry)') {
                stat_id  API_MOBILE;   # for mobile
            }

            ...
        }
    }

}
```

# Directives

stat
--------------------
**syntax:** *stat on | off*

**default:** *stat off*

**context:** *http, stream*

stat_log
--------------------
**syntax:** *stat_log \</path/to/log/file> \[level]*

**default:** *-*

**context:** *http, stream*

Configures logging.

Support both local `file` path, or `stderr`, or `syslog:`.
The second parameter is the log level.
For more details of supported params, refer to [this page from nginx.org](http://nginx.org/en/docs/ngx_core_module.html#error_log).

If not specified, stat log will be written to `/dev/log`.

stat_id
--------------------
**syntax:** *stat_id \<stat_id>*

**default:** *stat_id default*

**context:** *http, stream, server, location, if in location*

Sets the `stat_id` string by user defined variable.

This string is used to determine which `metrics` a request/session should be aggregated to.

stat_interval
------------------------
**syntax:** *stat_interval \<seconds>*

**default:** *stat_interval 60*

**context:** *http, stream*

Specifies the reporting interval.  Defaults to 60 seconds.

stat_perturb
------------------------
**syntax:** *stat_perturb on | off*

**default:** *stat_perturb off*

**context:** *http, stream*

Randomly staggers the reporting interval by 20% from the usual time.

# Usage

This module can be configured to writes metrics to local file, remote log server or local syslog device.

Open-source log-aggregation software such as logstash also support syslog input, which will help you establish a central log server.
See [samples/logstash/](samples/logstash/) for examples. [**Recommended**]

To collect logs with local syslog,
refer [Lax/ngx_http_stat_module-utils](http://github.com/Lax/ngx_http_stat_module-utils) to for sample configuration / utils.

## docker / docker-compose
To demonstrate with docker-compose, run

```
docker-compose build
docker-compose up -d
```

Open Grafana (address: `http://localhost:3000`) in your browser.

Create and configurate elasticsearch datasource with options:
```
Type: elasticsearch
URL: http://elasticsearch:9200
Version: 5.6+
Min time interval: 1m
```

Then import stat dashboard from  [`samples/stat-dashboard-grafana.json`](samples/stat-dashboard-grafana.json).


## Metrics log format

```
# HTTP
2018/05/14 14:18:18 [notice] 5#0: pid:5|from:1526278638|to:1526278659|stat_id:HTTP_ECHO_HELLO|requests:4872|bytes_in:438480|bytes_out:730800|latency_ms:0|upstream_latency_ms:0|200:4872
2018/05/14 14:18:18 [notice] 5#0: pid:5|from:1526278638|to:1526278659|stat_id:INDEX|requests:4849|bytes_in:421863|bytes_out:1857167|latency_ms:0|upstream_latency_ms:0|301:4849

# Stream
2018/05/14 14:18:22 [notice] 5#0: pid:5|from:1526278642|to:1526278659|stat_id:TCP_PROXY_ECHO|sessions:9723|bytes_in:860343|bytes_out:2587967|latency_ms:4133|upstream_latency_ms:3810|200:9723
```

Each line of the log output contains `metrics` for a particular `stat_id`,
which contains a list of key-values.

|  key name       |  meanings of values |
|-----------------|---------------------|
| `pid`           | pid of nginx worker process |
| `from` / `to`   | metric was collected from the `period` between these timestamps |
| `stat_id` | identify for the stat unit, set by `stat_id` directive |
| `requests`      | count of total requests processed in current period (HTTP module only) |
| `sessions`      | count of total sessions processed in current period (Stream module only) |
| `bytes_in`      | total bytes received by the server |
| `bytes_out`     | total bytes send out by the server |
| `latency_ms`    | sum of all requests/sessions' `$session_time`, in `millisecond` |
| `upstream_latency_ms`  | sum of `$upstream_response_time`, in `millisecond` |
| `200` / `302` / `400` / `404` / `500` ... | count of requests/sessions with status code `200`/`302`/`400`/`404`/`500`, etc. Notice the differences between http codes and stream codes |


---
## Installation

### Step 1

There are several ways to integrate traffic stat functions into NGINX.

* Download pre-build binaries from [Releases](https://github.com/Lax/ngx_stat_module/releases).

* Build the binaries from sources

```
# grab nginx source code from nginx.org, then cd to /path/to/nginx-src/
git clone https://github.com/Lax/ngx_stat_module.git

# to build as `static` module
./configure --prefix=/opt/nginx --with-stream --add-module=ngx_stat_module
make && make install


# to build as `dynamic` module
# both HTTP and STREAM module, target module file name is ngx_http_stat_module.so
./configure --prefix=/opt/nginx --with-stream --add-dynamic-module=ngx_stat_module

# only HTTP module, target module file name is ngx_http_stat_module.so
#./configure --prefix=/opt/nginx --add-dynamic-module=ngx_stat_module

# only STREAM module, target module file name is ngx_stream_stat_module.so
#./configure --prefix=/opt/nginx --without-http --add-dynamic-module=ngx_stat_module

make modules
```

### Step 2 (dynamic module only)

Add the following lines at the beginning of `nginx.conf`:

```
load_module modules/ngx_http_stat_module.so;

# for STREAM only build
#load_module modules/ngx_stream_stat_module.so;
```

### Step 3

```
http {
  stat        on;
  stat_log    logs/http-stat.log;
  stat_id     $hostname;

  ...
}

stream {
  stat        on;
  stat_log    logs/stream-stat.log;
  stat_id     $hostname;

  ...
}
```

## Visualization

Visualization with `Kibana` or `Grafana` is easy.
See [samples/](samples/) for examples.

---

# Branches

* master : main development branch.
* tag v0.1 or v2-freeze-20110526 : legacy release. works with nginx version(0.7.xx, 0.8.xx), nginx 0.9 is not tested. didn't work with nginx above 1.0.x.

# Contributing

1. Fork it ( https://github.com/Lax/ngx_stat_module/fork )
2. Create your feature branch (`git checkout -b my-new-feature`)
3. Commit your changes (`git commit -am 'Add some feature'`)
4. Push to the branch (`git push origin my-new-feature`)
5. Create a new Pull Request

[Known issues](https://github.com/Lax/ngx_stat_module/issues?q=)

# Author

Liu Lantao [Github@Lax](https://github.com/Lax)

[Contributors](https://github.com/Lax/ngx_stat_module/graphs/contributors)

## Contributors

### Code Contributors

This project exists thanks to all the people who contribute. [[Contribute](CONTRIBUTING.md)].
<a href="https://github.com/Lax/ngx_stat_module/graphs/contributors"><img src="https://opencollective.com/traffic-acctiong-nginx-module/contributors.svg?width=890&button=false" /></a>

### Financial Contributors

Become a financial contributor and help us sustain our community. [[Contribute](https://opencollective.com/traffic-acctiong-nginx-module/contribute)]

#### Individuals

<a href="https://opencollective.com/traffic-acctiong-nginx-module"><img src="https://opencollective.com/traffic-acctiong-nginx-module/individuals.svg?width=890"></a>

#### Organizations

Support this project with your organization. Your logo will show up here with a link to your website. [[Contribute](https://opencollective.com/traffic-acctiong-nginx-module/contribute)]

<a href="https://opencollective.com/traffic-acctiong-nginx-module/organization/0/website"><img src="https://opencollective.com/traffic-acctiong-nginx-module/organization/0/avatar.svg"></a>
<a href="https://opencollective.com/traffic-acctiong-nginx-module/organization/1/website"><img src="https://opencollective.com/traffic-acctiong-nginx-module/organization/1/avatar.svg"></a>
<a href="https://opencollective.com/traffic-acctiong-nginx-module/organization/2/website"><img src="https://opencollective.com/traffic-acctiong-nginx-module/organization/2/avatar.svg"></a>
<a href="https://opencollective.com/traffic-acctiong-nginx-module/organization/3/website"><img src="https://opencollective.com/traffic-acctiong-nginx-module/organization/3/avatar.svg"></a>
<a href="https://opencollective.com/traffic-acctiong-nginx-module/organization/4/website"><img src="https://opencollective.com/traffic-acctiong-nginx-module/organization/4/avatar.svg"></a>
<a href="https://opencollective.com/traffic-acctiong-nginx-module/organization/5/website"><img src="https://opencollective.com/traffic-acctiong-nginx-module/organization/5/avatar.svg"></a>
<a href="https://opencollective.com/traffic-acctiong-nginx-module/organization/6/website"><img src="https://opencollective.com/traffic-acctiong-nginx-module/organization/6/avatar.svg"></a>
<a href="https://opencollective.com/traffic-acctiong-nginx-module/organization/7/website"><img src="https://opencollective.com/traffic-acctiong-nginx-module/organization/7/avatar.svg"></a>
<a href="https://opencollective.com/traffic-acctiong-nginx-module/organization/8/website"><img src="https://opencollective.com/traffic-acctiong-nginx-module/organization/8/avatar.svg"></a>
<a href="https://opencollective.com/traffic-acctiong-nginx-module/organization/9/website"><img src="https://opencollective.com/traffic-acctiong-nginx-module/organization/9/avatar.svg"></a>

# License

[BSD-2-Clause](LICENSE)


[![FOSSA Status](https://app.fossa.io/api/projects/git%2Bgithub.com%2FLax%2Fngx_stat_module.svg?type=large)](https://app.fossa.io/projects/git%2Bgithub.com%2FLax%2Fngx_stat_module?ref=badge_large)

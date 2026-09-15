#!/usr/bin/perl

use strict;
use warnings;
use FindBin;

BEGIN {
    unshift @INC, "$ENV{NGINX_TESTS}/lib" if $ENV{NGINX_TESTS};
    chdir $FindBin::Bin;
}

use Test::More;
use Test::Nginx;
use Test::Nginx::Stream qw/ stream /;


plan skip_all => 'ngx_condition_module build not selected'
    unless $ENV{NGX_STAT_CONDITION};

my $t = Test::Nginx->new()->has(qw/http stream/)->plan(20);
my @modules = grep { $_ } ($ENV{NGX_STAT_TEST_MODULE} || '',
    $ENV{NGX_STAT_TEST_STREAM_MODULE} || '');
my $load = join '', map { "load_module $_;\n" } @modules;

$t->write_file_expand('nginx.conf', <<"EOF");
$load
%%TEST_GLOBALS%%

daemon off;
events {}

http {
    stat_interval 1s;
    access_log off;
    stat_time_field traffic from format="%Y" timezone=gmt type=start;
    stat_group_field traffic path \$uri;
    stat_metric_field traffic requests 1;
    stat_group_field shared key fixed;
    stat_metric_field shared requests 1;
    stat_group_field inactive key fixed;
    stat_metric_field inactive requests 1;
    stat_group_field union path \$uri;
    stat_metric_field union requests 1;
    condition yes bool true;
    condition no bool false;
    condition is_api str_eq \$uri /api;
    condition is_vip str_eq \$uri /vip;

    server {
        listen 127.0.0.1:%%PORT_8080%%;
        stat_log %%TESTDIR%%/condition-main.json traffic format=json;

        when is_api {
            stat_log %%TESTDIR%%/union-api.json union format=json;
        }
        when is_vip {
            stat_log %%TESTDIR%%/union-vip.json union format=json;
        }

        location = /api {
            return 200 api;
        }
        location = /vip {
            return 200 vip;
        }
        location /true {
            when yes {
                stat_log off;
            }
            stat_log %%TESTDIR%%/condition-after-true.log traffic;
            return 200 true;
        }
        location /false {
            when no {
                stat_log off;
            }
            stat_log %%TESTDIR%%/condition-after-false.log traffic;
            return 200 false;
        }
        location /shared {
            when yes {
                stat_log %%TESTDIR%%/shared-a.json shared format=json;
            }
            when yes {
                stat_log %%TESTDIR%%/shared-b.json shared format=json;
            }
            return 200 shared;
        }
        location /inactive {
            when no {
                stat_log %%TESTDIR%%/inactive.json inactive format=json;
            }
            return 200 inactive;
        }
    }
}

stream {
    stat_interval 1s;
    access_log off;
    stat_group_field stream_condition key fixed;
    stat_metric_field stream_condition sessions 1;

    server {
        listen 127.0.0.1:%%PORT_8081%%;
        condition yes bool true;
        condition no bool false;

        when yes {
            stat_log %%TESTDIR%%/stream-hit.json stream_condition format=json;
        }
        when no {
            stat_log %%TESTDIR%%/stream-miss.json stream_condition format=json;
        }
        return ok;
    }
}
EOF

$t->run();
like(http_get('/true'), qr/200 OK.*true/s, 'conditional off request is served');
like(http_get('/false'), qr/200 OK.*false/s, 'unmatched off request is served');
like(http_get('/shared'), qr/200 OK.*shared/s,
     'multiple matching sinks request is served');
like(http_get('/inactive'), qr/200 OK.*inactive/s,
     'unmatched-only request is served');
like(http_get('/api'), qr/200 OK.*api/s,
     'first conditional sink request is served');
like(http_get('/vip'), qr/200 OK.*vip/s,
     'second conditional sink request is served');
is(stream('127.0.0.1:' . port(8081))->io('condition'), 'ok',
   'Stream conditional request is served');

for (1 .. 30) {
    last if -s $t->testdir() . '/condition-main.json'
        && -s $t->testdir() . '/shared-a.json'
        && -s $t->testdir() . '/shared-b.json'
        && -s $t->testdir() . '/union-api.json'
        && -s $t->testdir() . '/union-vip.json'
        && -s $t->testdir() . '/stream-hit.json';
    select undef, undef, undef, 0.1;
}

ok(-s $t->testdir() . '/condition-main.json',
   'server sink flushes conditional requests');
ok(!-e $t->testdir() . '/condition-after-true.log',
   'stat_log off stops later sinks when condition matches');
ok(-s $t->testdir() . '/condition-after-false.log',
   'later sink runs when off condition does not match');

$t->stop();
like($t->read_file('condition-main.json'),
    qr/^\{"from":"\d{4}","path":"\/api","requests":1\}\n/m,
    'server-level condition output uses configured fields');

my $shared_a = $t->read_file('shared-a.json');
my $shared_b = $t->read_file('shared-b.json');
like($shared_a, qr/^\{"key":"fixed","requests":1\}\n\z/,
     'first matching sink receives one shared update');
is($shared_b, $shared_a,
   'second matching sink receives the same shared bucket');
ok(!-e $t->testdir() . '/inactive.json',
   'a false condition does not activate its runtime');
my $union_api = $t->read_file('union-api.json');
my $union_vip = $t->read_file('union-vip.json');
is($union_vip, $union_api,
   'sinks activated by different requests receive one shared pool');
like($union_api, qr/"path":"\/api","requests":1/,
     'shared pool contains the first conditional request');
like($union_api, qr/"path":"\/vip","requests":1/,
     'shared pool contains the second conditional request');
my $union_lines = () = $union_api =~ /^\{/mg;
is($union_lines, 2, 'shared pool contains exactly two buckets');
like($t->read_file('stream-hit.json'),
     qr/^\{"key":"fixed","sessions":1\}\n\z/,
     'Stream matching sink is active');
ok(!-e $t->testdir() . '/stream-miss.json',
   'Stream false condition leaves its sink inactive');

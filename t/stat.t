#!/usr/bin/perl

use strict;
use warnings;
use FindBin;
use IO::Socket::INET;

BEGIN {
    unshift @INC, "$ENV{NGINX_TESTS}/lib" if $ENV{NGINX_TESTS};
    chdir $FindBin::Bin;
}

use Test::More;
use Test::Nginx;
use Test::Nginx::Stream qw/ stream /;


my $t = Test::Nginx->new()->has(qw/http stream/)->plan(17);
my @modules = grep { $_ } ($ENV{NGX_STAT_TEST_MODULE} || '',
    $ENV{NGX_STAT_TEST_STREAM_MODULE} || '');
my $load = join '', map { "load_module $_;\n" } @modules;

$t->write_file_expand('nginx.conf', <<"EOF");
$load
%%TEST_GLOBALS%%

daemon off;

events {
}

http {
    stat_interval 1s;
    access_log off;

    stat_time_field traffic from format="%Y" timezone=gmt quote=on type=start;
    stat_time_field traffic to format="%Y" timezone=gmt quote=on type=end;
    stat_time_field traffic interval type=interval;
    stat_group_field traffic host \$host quote=on;
    stat_group_field traffic status \$status;
    stat_group_field traffic key \$http_x_key quote=on;
    stat_metric_field traffic request_bytes \$request_length;
    stat_metric_field traffic response_bytes \$bytes_sent;

    stat_group_field server_traffic host \$host quote=on;
    stat_metric_field server_traffic requests 1;

    stat_log %%TESTDIR%%/http-main.log traffic;
    stat_log %%TESTDIR%%/http-main.json traffic format=json;

    server {
        listen 127.0.0.1:%%PORT_8080%%;

        location / {
            return 200 ok;
        }

        location = /off {
            stat_log off;
            return 200 off;
        }
    }

    server {
        listen 127.0.0.1:%%PORT_8083%%;
        stat_log %%TESTDIR%%/http-server.log server_traffic format=default;

        location / {
            return 200 server;
        }
    }
}

stream {
    stat_interval 1s;
    access_log off;

    stat_time_field stream_stat from format="%Y" timezone=gmt type=start;
    stat_time_field stream_stat to format="%Y" timezone=gmt type=end;
    stat_time_field stream_stat interval type=interval;
    stat_group_field stream_stat address \$server_addr;
    stat_metric_field stream_stat bytes \$bytes_sent;
    stat_metric_field stream_stat sessions 1;

    stat_group_field stream_server_stat address \$server_addr;
    stat_metric_field stream_server_stat sessions 1;

    stat_log %%TESTDIR%%/stream-main.json stream_stat format=json;

    upstream echo {
        server 127.0.0.1:%%PORT_8081%%;
    }

    server {
        listen 127.0.0.1:%%PORT_8082%%;
        proxy_pass echo;
    }

    server {
        listen 127.0.0.1:%%PORT_8084%%;
        stat_log %%TESTDIR%%/stream-server.log stream_server_stat;
        proxy_pass echo;
    }
}

EOF

$t->run_daemon(\&echo_daemon);
$t->run();

like(http("GET / HTTP/1.0\nHost: localhost\nX-Key: a\"b\n\n"),
     qr/200 OK.*ok/s, 'HTTP request is served');
like(http_get('/off'), qr/200 OK.*off/s, 'HTTP stat_log off request is served');
like(http_get('/', PeerAddr => '127.0.0.1:' . port(8083)),
     qr/200 OK.*server/s, 'HTTP server-level sink request is served');
stream('127.0.0.1:' . port(8082))->io('stat-stream');
stream('127.0.0.1:' . port(8084))->io('stat-server');

for (1 .. 30) {
    last if -s $t->testdir() . '/http-main.log'
        && -s $t->testdir() . '/http-main.json'
        && -s $t->testdir() . '/http-server.log'
        && -s $t->testdir() . '/stream-main.json'
        && -s $t->testdir() . '/stream-server.log';
    select undef, undef, undef, 0.1;
}

ok(-s $t->testdir() . '/http-main.log',
   'HTTP default sink flushes at stat_interval');
ok(-s $t->testdir() . '/http-main.json',
   'HTTP JSON sink flushes at stat_interval');
ok(-s $t->testdir() . '/http-server.log',
   'HTTP server sink flushes at stat_interval');
ok(-s $t->testdir() . '/stream-main.json',
   'Stream main sink flushes at stat_interval');
ok(-s $t->testdir() . '/stream-server.log',
   'Stream server sink flushes at stat_interval');

$t->stop();

my $http_main = $t->read_file('http-main.log');
my $http_json = $t->read_file('http-main.json');
my $http_server = $t->read_file('http-server.log');
my $stream_json = $t->read_file('stream-main.json');
my $stream_server = $t->read_file('stream-server.log');

like($http_main,
    qr/^"\d{4}" "\d{4}" \d+ "localhost" 200 "a\\x22b" \d+ \d+\n\z/,
    'HTTP inherited default sink receives only its effective scope');
like($http_json,
    qr/^\{"from":"\d{4}","to":"\d{4}","interval":\d+,"host":"localhost","status":"200","key":"a\\"b","request_bytes":\d+,"response_bytes":\d+\}\n\z/,
    'HTTP main sink is inherited without additive server sinks');
like($http_server,
    qr/^"localhost" 1\n\z/,
    'HTTP server sink overrides inherited main sinks');
unlike($http_server, qr/\|/, 'HTTP default output does not use pipe separators');
like($stream_json,
    qr/^\{"from":"\d{4}","to":"\d{4}","interval":\d+,"address":"127\.0\.0\.1","bytes":\d+,"sessions":1\}\n\z/,
    'Stream main sink is inherited by an unconfigured server');
like($stream_server,
    qr/^127\.0\.0\.1 1\n\z/,
    'Stream server sink overrides the inherited main sink');
unlike($http_main, qr/\b(?:event_id|batch_id|worker_id|worker_pid)\b/,
       'HTTP output has no implicit fields');
unlike($stream_json, qr/\b(?:event_id|batch_id|worker_id|worker_pid)\b/,
       'Stream output has no implicit fields');
unlike($http_server, qr/\|/, 'HTTP sink keeps whitespace serialization');

undef $t;


sub echo_daemon {
    my $server = IO::Socket::INET->new(
        Proto => 'tcp',
        LocalAddr => '127.0.0.1',
        LocalPort => port(8081),
        Listen => 5,
        Reuse => 1,
    ) or die "Can't listen: $!";

    while (my $client = $server->accept()) {
        my $buf;
        $client->recv($buf, 4096);
        $client->send($buf) if defined $buf;
        close $client;
    }
}

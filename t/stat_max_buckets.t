#!/usr/bin/perl

use strict;
use warnings;
use FindBin;
use JSON::PP qw/ decode_json /;

BEGIN {
    unshift @INC, "$ENV{NGINX_TESTS}/lib" if $ENV{NGINX_TESTS};
    chdir $FindBin::Bin;
}

use Test::More;
use Test::Nginx;
use Test::Nginx::Stream qw/ stream /;


my $t = Test::Nginx->new()->has(qw/http stream stream_return/)->plan(14);
my @modules = grep { $_ } ($ENV{NGX_STAT_TEST_MODULE} || '',
    $ENV{NGX_STAT_TEST_STREAM_MODULE} || '');
my $load = join '', map { "load_module $_;\n" } @modules;

$t->write_file_expand('nginx.conf', $load . <<'EOF');
%%TEST_GLOBALS%%

daemon off;

events {
}

http {
    %%TEST_GLOBALS_HTTP%%

    access_log off;
    stat_interval 60s;
    stat_max_buckets 1;
    stat_time_field traffic from type=start;
    stat_time_field traffic to type=end;
    stat_group_field traffic key $arg_key;
    stat_metric_field traffic requests 1;
    stat_log %%TESTDIR%%/http.log traffic format=json;

    server {
        listen 127.0.0.1:%%PORT_8080%%;
        return 200 ok;
    }
}

stream {
    %%TEST_GLOBALS_STREAM%%

    access_log off;
    stat_interval 60s;
    stat_max_buckets 1;
    stat_time_field sessions from type=start;
    stat_time_field sessions to type=end;
    stat_group_field sessions key $server_port;
    stat_metric_field sessions count 1;
    stat_log %%TESTDIR%%/stream.log sessions format=json;

    server {
        listen 127.0.0.1:%%PORT_8081%%;
        return ok;
    }

    server {
        listen 127.0.0.1:%%PORT_8082%%;
        return ok;
    }
}

EOF

$t->run();

like(http_get('/?key=one'), qr/^HTTP\/1\.1 200 /,
     'HTTP first group is served');
like(http_get('/?key=two'), qr/^HTTP\/1\.1 200 /,
     'HTTP second group is served');
like(http_get('/?key=one'), qr/^HTTP\/1\.1 200 /,
     'HTTP kept group continues to be served');
is(stream('127.0.0.1:' . port(8081))->read(), 'ok',
   'Stream first group is served');
is(stream('127.0.0.1:' . port(8082))->read(), 'ok',
   'Stream second group is served');
is(stream('127.0.0.1:' . port(8081))->read(), 'ok',
   'Stream kept group continues to be served');

$t->stop();

my @http = grep { length } split /\n/, $t->read_file('http.log');
my @stream = grep { length } split /\n/, $t->read_file('stream.log');
my $err = $t->read_file('error.log');

is(scalar @http, 1, 'HTTP max bucket limit keeps one group');
is(scalar @stream, 1, 'Stream max bucket limit keeps one group');

my $http_row = decode_json($http[0]);
my $stream_row = decode_json($stream[0]);

is($http_row->{key}, 'one', 'HTTP kept bucket matches first group');
is($http_row->{requests}, 2, 'HTTP kept bucket accumulates repeated requests');
is($stream_row->{key}, '' . port(8081),
   'Stream kept bucket matches first group');
is($stream_row->{count}, 2, 'Stream kept bucket accumulates repeated sessions');
like($err, qr/stat_max_buckets reached for "traffic"/,
     'HTTP stat_max_buckets warning is logged');
like($err, qr/stat_max_buckets reached for "sessions"/,
     'Stream stat_max_buckets warning is logged');

#!/usr/bin/perl

use strict;
use warnings;
use FindBin;
use IO::Socket::INET;
use JSON::PP qw/ decode_json /;

BEGIN {
    unshift @INC, "$ENV{NGINX_TESTS}/lib" if $ENV{NGINX_TESTS};
    chdir $FindBin::Bin;
}

use Test::More;
use Test::Nginx;
use Test::Nginx::Stream qw/ stream /;


my $t = Test::Nginx->new()->has(qw/http stream/)->plan(9);
my @modules = grep { $_ } ($ENV{NGX_STAT_TEST_MODULE} || '',
    $ENV{NGX_STAT_TEST_STREAM_MODULE} || '');
my $load = join '', map { "load_module $_;\n" } @modules;

$t->write_file_expand('nginx.conf', <<"EOF");
$load
%%TEST_GLOBALS%%

daemon off;
events {}

http {
    stat_interval 60s;
    access_log off;

    stat_time_field partial elapsed type=interval;
    stat_metric_field partial requests 1;
    stat_time_field inactive elapsed type=interval;
    stat_metric_field inactive requests 1;

    server {
        listen 127.0.0.1:%%PORT_8080%%;

        location = /partial {
            stat_log %%TESTDIR%%/http-partial.json partial format=json;
            return 200 partial;
        }

        location = /inactive {
            stat_log %%TESTDIR%%/http-inactive.json inactive format=json;
            return 200 inactive;
        }
    }
}

stream {
    stat_interval 60s;
    access_log off;

    stat_time_field partial elapsed type=interval;
    stat_metric_field partial sessions 1;

    upstream echo {
        server 127.0.0.1:%%PORT_8081%%;
    }

    server {
        listen 127.0.0.1:%%PORT_8082%%;
        stat_log %%TESTDIR%%/stream-partial.json partial format=json;
        proxy_pass echo;
    }
}
EOF

$t->run_daemon(\&echo_daemon);
$t->run();

like(http_get('/partial'), qr/200 OK.*partial/s,
     'HTTP partial-window request is served');
stream('127.0.0.1:' . port(8082))->io('partial');

$t->stop();

ok(-s $t->testdir() . '/http-partial.json',
   'HTTP graceful exit flushes a partial window');
ok(-s $t->testdir() . '/stream-partial.json',
   'Stream graceful exit flushes a partial window');

my $http = decode_json($t->read_file('http-partial.json'));
cmp_ok($http->{elapsed}, '>=', 0, 'HTTP partial interval is nonnegative');
cmp_ok($http->{elapsed}, '<', 60, 'HTTP partial interval uses exit time');
is($http->{requests}, 1, 'HTTP partial bucket is preserved');

my $stream = decode_json($t->read_file('stream-partial.json'));
cmp_ok($stream->{elapsed}, '<', 60, 'Stream partial interval uses exit time');
is($stream->{sessions}, 1, 'Stream partial bucket is preserved');
ok(!-e $t->testdir() . '/http-inactive.json',
   'an unused sink does not create output during exit');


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

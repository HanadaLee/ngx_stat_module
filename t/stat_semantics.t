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


my $t = Test::Nginx->new()->has(qw/http stream/)->plan(37);
my @modules = grep { $_ } ($ENV{NGX_STAT_TEST_MODULE} || '',
    $ENV{NGX_STAT_TEST_STREAM_MODULE} || '');
my $load = join '', map { "load_module $_;\n" } @modules;

$t->write_file_expand('nginx.conf', <<"EOF");
$load
%%TEST_GLOBALS%%

daemon off;
events {}

http {
    stat_interval 2s;
    access_log off;
    large_client_header_buffers 4 32k;

    stat_group_field collision left \$arg_left;
    stat_group_field collision right \$arg_right;
    stat_metric_field collision requests 1;

    stat_group_field metric key fixed;
    stat_metric_field metric good \$arg_good;
    stat_metric_field metric bad \$arg_bad;
    stat_metric_field metric requests 1;

    stat_group_field multi key fixed;
    stat_metric_field multi requests 1;

    stat_group_field lazy key fixed;
    stat_metric_field lazy requests 1;

    stat_group_field first key fixed;
    stat_metric_field first requests 1;

    stat_group_field later key fixed;
    stat_metric_field later requests 1;

    stat_metric_field ordered metric_b 2;
    stat_group_field ordered group_b B;
    stat_time_field ordered end format="END" timezone=gmt type=end;
    stat_metric_field ordered metric_a 1;
    stat_time_field ordered start format="START" timezone=gmt type=start;
    stat_group_field ordered group_a A;

    stat_time_field timezone plus "format=%z|%%z fixed"
        timezone=gmt+0530 type=start;
    stat_time_field timezone minus format="%z" timezone=gmt-0500 type=end;
    stat_time_field timezone seconds type=interval;
    stat_metric_field timezone requests 1;

    stat_group_field empty value \$arg_missing;
    stat_metric_field empty requests 1;

    stat_group_field large value \$http_x_large quote=on;
    stat_metric_field large requests 1;

    stat_group_field escaping raw \$http_x_value;
    stat_group_field escaping quoted \$http_x_value quote=on;
    stat_metric_field escaping requests 1;

    server {
        listen 127.0.0.1:%%PORT_8080%%;

        location = /collision {
            stat_log %%TESTDIR%%/collision.json collision format=json;
            return 200 collision;
        }

        location = /metric {
            stat_log %%TESTDIR%%/metric.json metric format=json;
            return 200 metric;
        }

        location = /multi {
            stat_log %%TESTDIR%%/multi-a.json multi format=json;
            stat_log %%TESTDIR%%/multi-b.log multi;
            return 200 multi;
        }

        location = /off {
            stat_log off;
            stat_log %%TESTDIR%%/lazy.json lazy format=json;
            return 200 off;
        }

        location = /control {
            stat_log %%TESTDIR%%/first.json first format=json;
            stat_log off;
            stat_log %%TESTDIR%%/later.json later format=json;
            return 200 control;
        }

        location = /order {
            stat_log %%TESTDIR%%/order.log ordered;
            stat_log %%TESTDIR%%/order.json ordered format=json;
            return 200 order;
        }

        location = /timezone {
            stat_log %%TESTDIR%%/timezone.json timezone format=json;
            return 200 timezone;
        }

        location = /empty {
            stat_log %%TESTDIR%%/empty.json empty format=json;
            return 200 empty;
        }

        location = /large {
            stat_log %%TESTDIR%%/large.json large format=json;
            return 200 large;
        }

        location = /escape {
            stat_log %%TESTDIR%%/escape.log escaping;
            stat_log %%TESTDIR%%/escape.json escaping format=json;
            return 200 escape;
        }
    }
}

stream {
    stat_interval 2s;
    access_log off;

    stat_time_field stream_multi start "format=%z|%%z fixed"
        timezone=gmt+0530 type=start;
    stat_group_field stream_multi bytes \$bytes_sent;
    stat_metric_field stream_multi sessions 1;

    upstream echo {
        server 127.0.0.1:%%PORT_8081%%;
    }

    server {
        listen 127.0.0.1:%%PORT_8082%%;
        stat_log %%TESTDIR%%/stream-a.json stream_multi format=json;
        stat_log %%TESTDIR%%/stream-b.log stream_multi;
        proxy_pass echo;
    }
}
EOF

$t->run_daemon(\&echo_daemon);
$t->run();

like(http_get('/collision?left=ab&right=c'), qr/200 OK.*collision/s,
     'first collision tuple is served');
like(http_get('/collision?left=a&right=bc'), qr/200 OK.*collision/s,
     'second collision tuple is served');
like(http_get('/metric?good=10&bad=invalid'), qr/200 OK.*metric/s,
     'invalid metric request is served');
like(http_get('/metric?good=20&bad=5'), qr/200 OK.*metric/s,
     'valid metric request is served');
like(http_get('/multi'), qr/200 OK.*multi/s,
     'multi-sink request is served');
like(http_get('/off'), qr/200 OK.*off/s,
     'unconditional off request is served');
like(http_get('/control'), qr/200 OK.*control/s,
     'ordered off request is served');
like(http_get('/order'), qr/200 OK.*order/s,
     'field order request is served');
like(http_get('/timezone'), qr/200 OK.*timezone/s,
     'fixed timezone request is served');
like(http_get('/empty'), qr/200 OK.*empty/s,
     'empty group value request is served');

my $large = 'x' x 20000;
like(http("GET /large HTTP/1.0\nHost: localhost\nX-Large: $large\n\n"),
     qr/200 OK.*large/s, 'large group value request is served');
like(http("GET /escape HTTP/1.0\nHost: localhost\n"
          . "X-Value: hello world\"\\\n\n"),
     qr/200 OK.*escape/s, 'default escaping request is served');

stream('127.0.0.1:' . port(8082))->io('a');
stream('127.0.0.1:' . port(8082))->io('bb');

my @files = qw/collision.json metric.json multi-a.json multi-b.log
    first.json order.log order.json timezone.json empty.json large.json
    escape.log escape.json stream-a.json stream-b.log/;

for (1 .. 60) {
    last unless grep { !-s $t->testdir() . "/$_" } @files;
    select undef, undef, undef, 0.1;
}

my $flushed_size = -s $t->testdir() . '/multi-a.json';
select undef, undef, undef, 2.2;
is(-s $t->testdir() . '/multi-a.json', $flushed_size,
   'an empty window emits no records');

$t->stop();

my @collision = json_lines($t->read_file('collision.json'));
is(scalar @collision, 2, 'length-encoded group key creates two buckets');
my %collision;
for my $entry (@collision) {
    $collision{$entry->{left} . ':' . $entry->{right}} = $entry->{requests};
}
is($collision{'ab:c'}, 1, 'ab and c tuple remains distinct');
is($collision{'a:bc'}, 1, 'a and bc tuple remains distinct');

my ($metric) = json_lines($t->read_file('metric.json'));
is_deeply($metric, { key => 'fixed', good => 30, bad => 5, requests => 2 },
          'invalid metric skips only its own update');

my ($multi_a) = json_lines($t->read_file('multi-a.json'));
is_deeply($multi_a, { key => 'fixed', requests => 1 },
          'same stat is accumulated once for multiple sinks');
like($t->read_file('multi-b.log'), qr/^fixed 1\n\z/,
     'second sink receives the shared bucket');

ok(!-e $t->testdir() . '/lazy.json',
   'off before a sink leaves its runtime inactive');
my ($first) = json_lines($t->read_file('first.json'));
is($first->{requests}, 1, 'off preserves an earlier sink');
ok(!-e $t->testdir() . '/later.json',
   'off stops a later sink with another stat name');

like($t->read_file('order.log'), qr/^END START B A 2 1\n\z/,
     'default field order is category then declaration order');
like($t->read_file('order.json'),
     qr/^\{"end":"END","start":"START","group_b":"B","group_a":"A","metric_b":2,"metric_a":1\}\n\z/,
     'JSON uses the same field order');

my ($timezone) = json_lines($t->read_file('timezone.json'));
is($timezone->{plus}, '+0530|%z fixed',
   'fixed timezone preserves strftime escaped percent semantics');
is($timezone->{minus}, '-0500', 'negative fixed timezone is formatted');
is($timezone->{seconds}, 2, 'interval is a JSON number');

my ($empty) = json_lines($t->read_file('empty.json'));
is($empty->{value}, '', 'empty group value creates a bucket');
is($empty->{requests}, 1, 'empty group bucket is accumulated');

my ($large_json) = json_lines($t->read_file('large.json'));
is(length($large_json->{value}), 20000,
   'records larger than the former fixed buffer are complete');
is($large_json->{requests}, 1, 'large record keeps following fields');

like($t->read_file('escape.log'),
     qr/^hello world\\x22\\x5C "hello world\\x22\\x5C" 1\n\z/,
     'default escaping is independent from quote delimiters');
my ($escape_json) = json_lines($t->read_file('escape.json'));
is($escape_json->{raw}, "hello world\"\\",
   'JSON uses standard escaping for quote=off');
is($escape_json->{quoted}, $escape_json->{raw},
   'JSON ignores quote configuration');

my @stream_a = json_lines($t->read_file('stream-a.json'));
is(scalar @stream_a, 2, 'Stream creates one bucket per group value');
is_deeply([sort map { $_->{sessions} } @stream_a], [1, 1],
          'Stream updates a shared stat once per session');
like($t->read_file('stream-b.log'),
     qr/^(?:\+0530\|%z fixed 1 1\n\+0530\|%z fixed 2 1\n|\+0530\|%z fixed 2 1\n\+0530\|%z fixed 1 1\n)\z/,
     'Stream preserves escaped percent in fixed timezone output');


sub json_lines {
    return map { decode_json($_) } grep { length } split /\n/, $_[0];
}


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

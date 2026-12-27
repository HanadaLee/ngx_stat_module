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


my $t = Test::Nginx->new()->has(qw/http stream/)->plan(95);
my @modules = grep { $_ } ($ENV{NGX_STAT_TEST_MODULE} || '',
    $ENV{NGX_STAT_TEST_STREAM_MODULE} || '');
my $load = join '', map { "load_module $_;\n" } @modules;

check_config('http', <<'EOF', undef, 'HTTP main directives');
stat_interval 1s;
stat_time_field traffic from type=start;
stat_group_field traffic host $host;
stat_metric_field traffic bytes $bytes_sent;
stat_log %%TESTDIR%%/stat.log traffic;
EOF

check_config('http server', <<'EOF', undef, 'HTTP server stat_log');
server { listen 127.0.0.1:%%PORT_8080%%;
    stat_log %%TESTDIR%%/stat.log traffic format=json;
}
EOF

check_config('http location', <<'EOF', undef, 'HTTP location stat_log');
server { listen 127.0.0.1:%%PORT_8080%%;
    location / {
        stat_log %%TESTDIR%%/stat.log traffic;
        return 200 ok;
    }
}
EOF

check_config('stream server', <<'EOF', undef, 'Stream server stat_log');
server { listen 127.0.0.1:%%PORT_8081%%;
    stat_log %%TESTDIR%%/stat.log traffic;
}
EOF

check_config('http', <<'EOF', undef, 'HTTP field names are unrestricted');
stat_time_field custom event_id type=start;
stat_time_field custom time_local type=end;
stat_group_field custom batch_id fixed;
stat_group_field custom zone fixed;
stat_metric_field custom worker_id 1;
stat_metric_field custom worker_pid 1;
stat_log %%TESTDIR%%/custom.log custom;
EOF

check_config('stream', <<'EOF', undef, 'Stream field names are unrestricted');
stat_time_field custom event_id type=start;
stat_time_field custom time_local type=end;
stat_group_field custom batch_id fixed;
stat_group_field custom zone fixed;
stat_metric_field custom worker_id 1;
stat_metric_field custom worker_pid 1;
stat_log %%TESTDIR%%/custom.log custom;
EOF

check_config('http', 'stat_log %%TESTDIR%%/stat.log traffic format=text;',
    qr/invalid stat_log format/, 'format=text is rejected');
check_config('http', 'stat_log %%TESTDIR%%/stat.log traffic period=1s;',
    qr/invalid parameter/, 'period parameter is rejected');
check_config('http', 'stat_log %%TESTDIR%%/missing unknown;',
    qr/unknown stat "unknown" in stat_log/, 'unknown stat is rejected');
check_config('http', <<'EOF', qr/duplicate stat field/, 'duplicate fields are rejected');
stat_group_field traffic host $host;
stat_metric_field traffic host $bytes_sent;
EOF
check_config('http', <<'EOF', qr/duplicate stat time type/, 'duplicate time type is rejected');
stat_time_field traffic begin type=start;
EOF
check_config('http', 'stat_time_field traffic interval quote=on type=interval;',
    qr/not allowed for interval/, 'interval options are rejected');
check_config('http', 'stat_time_field traffic begin timezone=gmt+0860 type=start;',
    qr/invalid timezone/, 'invalid timezone is rejected');
check_config('http', 'stat_log off traffic;',
    qr/invalid parameter/, 'stat_log off arguments are rejected');
check_config('http server',
    'server { listen 127.0.0.1:%%PORT_8080%%; stat_time_field traffic from type=start; }',
    qr/"stat_time_field" directive is not allowed here/,
    'HTTP server cannot define schema');
check_config('http location',
    'server { listen 127.0.0.1:%%PORT_8080%%; location / { stat_group_field traffic host $host; } }',
    qr/"stat_group_field" directive is not allowed here/,
    'HTTP location cannot define schema');
check_config('stream server',
    'server { listen 127.0.0.1:%%PORT_8081%%; stat_metric_field traffic bytes $bytes_sent; }',
    qr/"stat_metric_field" directive is not allowed here/,
    'Stream server cannot define schema');

check_config('http', <<'EOF', undef, 'HTTP forward stat reference');
stat_log %%TESTDIR%%/forward.log forward;
stat_metric_field forward requests 1;
EOF
check_config('stream', <<'EOF', undef, 'Stream forward stat reference');
stat_log %%TESTDIR%%/forward.log forward;
stat_metric_field forward sessions 1;
EOF
check_config('http', 'stat_max_buckets 10;', undef,
    'HTTP stat_max_buckets is accepted');
check_config('stream', 'stat_max_buckets 10;', undef,
    'Stream stat_max_buckets is accepted');
check_config('http', 'stat_max_buckets -1;',
    qr/"stat_max_buckets" directive invalid number/,
    'negative stat_max_buckets is rejected');

check_config('http', <<'EOF', undef, 'valid timezone forms');
stat_time_field local_time value timezone=local type=start;
stat_time_field gmt_time value timezone=gmt type=start;
stat_time_field east_time value timezone=gmt+2359 type=start;
stat_time_field west_time value timezone=gmt-2359 type=start;
EOF

check_config('http', <<'EOF', qr/duplicate stat time type/, 'HTTP duplicate interval type is rejected');
stat_time_field traffic duration type=interval;
stat_time_field traffic seconds type=interval;
EOF
check_config('stream', <<'EOF', qr/duplicate stat time type/, 'Stream duplicate interval type is rejected');
stat_time_field traffic duration type=interval;
stat_time_field traffic seconds type=interval;
EOF
check_config('http',
    'stat_time_field clock value format="%Y" format="%m" type=start;',
    qr/duplicate parameter/, 'duplicate time format is rejected');
check_config('http',
    'stat_time_field clock value timezone=local timezone=gmt type=start;',
    qr/duplicate parameter/, 'duplicate timezone is rejected');
check_config('http',
    'stat_time_field clock value quote=on quote=off type=start;',
    qr/duplicate parameter/, 'duplicate time quote is rejected');
check_config('http',
    'stat_time_field clock value type=start type=end;',
    qr/duplicate parameter/, 'duplicate time type parameter is rejected');
check_config('http', 'stat_time_field clock value timezone=gmt;',
    qr/requires type/, 'missing time type is rejected');
check_config('http', 'stat_time_field clock value unknown=x type=start;',
    qr/invalid parameter/, 'unknown time parameter is rejected');
check_config('http',
    'stat_time_field clock value format="%Y" type=interval;',
    qr/not allowed for interval/, 'interval format is rejected');
check_config('http',
    'stat_time_field clock value timezone=gmt type=interval;',
    qr/not allowed for interval/, 'interval timezone is rejected');

for my $timezone (qw/gmt+8 gmt+800 gmt+2500 gmt+12x0/) {
    check_config('http',
        "stat_time_field clock value timezone=$timezone type=start;",
        qr/invalid timezone/, "timezone $timezone is rejected");
}

check_config('http', 'stat_group_field group value fixed quote=true;',
    qr/invalid parameter/, 'non-nginx group quote is rejected');
check_config('http',
    'stat_group_field group value fixed quote=on quote=off;',
    qr/invalid parameter/, 'duplicate group quote is rejected');
check_config('http',
    'stat_log %%TESTDIR%%/stat.log traffic format=json format=default;',
    qr/invalid parameter/, 'duplicate stat_log format is rejected');
check_config('http',
    'stat_log %%TESTDIR%%/stat.log traffic format=raw;',
    qr/invalid stat_log format/, 'unknown stat_log format is rejected');
check_config('http', 'stat_log off format=json;',
    qr/invalid parameter/, 'stat_log off format is rejected');

check_config('http server',
    'server { listen 127.0.0.1:%%PORT_8080%%; stat_interval 2s; }',
    qr/"stat_interval" directive is not allowed here/,
    'HTTP server cannot set stat_interval');
check_config('http location',
    'server { listen 127.0.0.1:%%PORT_8080%%; location / { stat_interval 2s; } }',
    qr/"stat_interval" directive is not allowed here/,
    'HTTP location cannot set stat_interval');
check_config('stream server',
    'server { listen 127.0.0.1:%%PORT_8081%%; stat_interval 2s; }',
    qr/"stat_interval" directive is not allowed here/,
    'Stream server cannot set stat_interval');
check_config('http', 'stat_metric_field extra value 1 unexpected;',
    qr/invalid number of arguments/, 'metric options are rejected');

check_config('stream',
    'stat_time_field clock value timezone=local timezone=gmt type=start;',
    qr/duplicate parameter/, 'Stream duplicate timezone is rejected');
check_config('stream',
    'stat_time_field clock value quote=on type=interval;',
    qr/not allowed for interval/, 'Stream interval options are rejected');
check_config('stream',
    'stat_time_field clock value timezone=gmt+0860 type=start;',
    qr/invalid timezone/, 'Stream invalid timezone is rejected');
check_config('stream', 'stat_group_field group value fixed quote=true;',
    qr/invalid parameter/, 'Stream non-nginx group quote is rejected');
check_config('stream',
    'stat_log %%TESTDIR%%/stat.log traffic format=raw;',
    qr/invalid stat_log format/, 'Stream unknown stat_log format is rejected');
check_config('stream',
    'stat_log %%TESTDIR%%/stat.log traffic period=1s;',
    qr/invalid parameter/, 'Stream period parameter is rejected');
check_config('stream', 'stat_log off traffic;',
    qr/invalid parameter/, 'Stream stat_log off arguments are rejected');
check_config('http', 'stat_interval 0;',
    qr/must be greater than zero/, 'zero stat_interval is rejected');


sub check_config {
    my ($scope, $body, $error, $label) = @_;
    my ($subsystem) = split / /, $scope;
    my $fields = $subsystem eq 'http'
        ? <<'HTTP'
stat_time_field traffic from type=start;
stat_group_field traffic host $host;
stat_metric_field traffic bytes $bytes_sent;
HTTP
        : <<'STREAM';
stat_time_field traffic from type=start;
stat_group_field traffic address $server_addr;
stat_metric_field traffic bytes $bytes_sent;
STREAM
    my $context = $body;

    if ($scope eq 'http') {
        $context = $label eq 'HTTP main directives'
            ? $body : $fields . $body;
    } elsif ($scope eq 'http server') {
        $context = $fields . $body;
    } elsif ($scope eq 'http location') {
        $context = $fields . $body;
    } elsif ($scope eq 'stream') {
        $context = $fields . $body;
    } elsif ($scope eq 'stream server') {
        $context = $fields . $body;
    }

    $t->write_file_expand('nginx.conf', <<"EOF");
$load
%%TEST_GLOBALS%%
events {}

$subsystem {
    access_log off;
    $context
}
EOF

    my $pid = fork();
    die "Unable to fork: $!" unless defined $pid;
    if ($pid == 0) {
        open STDOUT, '>', $t->testdir() . '/config.out' or die $!;
        open STDERR, '>&', \*STDOUT or die $!;
        exec($Test::Nginx::NGINX, '-t', '-p', $t->testdir() . '/',
             '-c', 'nginx.conf', '-e', 'stderr') or die "Unable to exec: $!";
    }

    waitpid($pid, 0);
    my $status = $?;
    my $output = $t->read_file('config.out');
    if (defined $error) {
        isnt($status, 0, "$label rejected") or diag($output);
        like($output, $error, "$label diagnostic");
    } else {
        is($status, 0, "$label accepted") or diag($output);
    }
}

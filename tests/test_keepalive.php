<?php
/**
 * HTTP/2 keepalive wire tests (default current-thread and GRPC_PHP_RS_RUNTIME=multi-thread).
 */
declare(strict_types=1);

$runtime = getenv('GRPC_PHP_RS_RUNTIME') ?: 'current-thread';
$isMultiThread = in_array($runtime, ['multi-thread', 'multi_thread', 'mt'], true);

echo "=== HTTP/2 Keepalive Tests (runtime={$runtime}) ===\n\n";

$tests = 0;
$passed = 0;

function check(string $name, bool $ok, string $detail = ''): void {
    global $tests, $passed;
    $tests++;
    if ($ok) {
        $passed++;
        echo "  ✓ {$name}" . ($detail !== '' ? " ({$detail})" : '') . "\n";
    } else {
        echo "  ✗ {$name}" . ($detail !== '' ? ": {$detail}" : '') . "\n";
    }
}

function encode_payload(string $data): string {
    if ($data === '') return '';
    return "\x0a" . chr(strlen($data)) . $data;
}

function spy_cmd(string $cmd): string {
    $sock = @stream_socket_client('tcp://127.0.0.1:50055', $errno, $errstr, 2.0);
    if ($sock === false) {
        fwrite(STDERR, "FATAL: cannot reach h2 spy control port 127.0.0.1:50055: {$errstr}\n");
        exit(1);
    }
    fwrite($sock, $cmd . "\n");
    $resp = (string)stream_get_contents($sock);
    fclose($sock);
    return trim($resp);
}

function spy_reset(): void {
    $resp = spy_cmd('RESET');
    if ($resp !== 'OK') {
        fwrite(STDERR, "FATAL: unexpected RESET reply: {$resp}\n");
        exit(1);
    }
}

/** @return array{normal: array{connections:int,client_pings:int,dropped_ping_acks:int}, blackhole: array{connections:int,client_pings:int,dropped_ping_acks:int}} */
function spy_stats(): array {
    $raw = spy_cmd('STATS');
    $decoded = json_decode($raw, true);
    if (!is_array($decoded) || !isset($decoded['normal'], $decoded['blackhole'])) {
        fwrite(STDERR, "FATAL: invalid STATS reply: {$raw}\n");
        exit(1);
    }
    return $decoded;
}

function echo_call(Grpc\Channel $ch, string $body = 'ping', int $deadlineMs = 3000): int {
    $call = new Grpc\Call(
        $ch,
        '/grpc.testing.TestService/Echo',
        Grpc\Timeval::now()->add(new Grpc\Timeval($deadlineMs * 1000)),
    );
    $r = $call->startBatch([
        Grpc\OP_SEND_INITIAL_METADATA => [],
        Grpc\OP_SEND_MESSAGE => ['message' => encode_payload($body)],
        Grpc\OP_SEND_CLOSE_FROM_CLIENT => true,
        Grpc\OP_RECV_INITIAL_METADATA => true,
        Grpc\OP_RECV_MESSAGE => true,
        Grpc\OP_RECV_STATUS_ON_CLIENT => true,
    ]);
    return $r->status->code;
}

$NORMAL = '127.0.0.1:50053';
$BLACKHOLE = '127.0.0.1:50054';

if ($isMultiThread) {
    spy_reset();
    $ch = new Grpc\Channel($NORMAL, [
        'credentials' => Grpc\ChannelCredentials::createInsecure(),
        'force_new' => true,
        'grpc.keepalive_time_ms' => 150,
        'grpc.keepalive_timeout_ms' => 500,
        'grpc.keepalive_permit_without_calls' => 1,
    ]);
    $c1 = echo_call($ch);
    usleep(900_000);
    $mid = spy_stats()['normal'];
    $c2 = echo_call($ch);
    $end = spy_stats()['normal'];
    $ch->close();
    unset($ch);
    check(
        'multi-thread: permit_without_calls=1 sends idle PINGs on one connection',
        $c1 === 0 && $c2 === 0 && $end['connections'] === 1 && $mid['client_pings'] >= 3,
        sprintf('c1=%d c2=%d conns=%d idle_pings=%d', $c1, $c2, $end['connections'], $mid['client_pings']),
    );

    spy_reset();
    $ch = new Grpc\Channel($NORMAL, [
        'credentials' => Grpc\ChannelCredentials::createInsecure(),
        'force_new' => true,
        'grpc.keepalive_time_ms' => 150,
        'grpc.keepalive_timeout_ms' => 500,
        'grpc.keepalive_permit_without_calls' => 0,
    ]);
    $c1 = echo_call($ch);
    usleep(900_000);
    $mid = spy_stats()['normal'];
    $c2 = echo_call($ch);
    $end = spy_stats()['normal'];
    $ch->close();
    unset($ch);
    check(
        'multi-thread: permit_without_calls=0 suppresses idle PINGs',
        $c1 === 0 && $c2 === 0 && $end['connections'] === 1 && $mid['client_pings'] === 0,
        sprintf('c1=%d c2=%d conns=%d idle_pings=%d', $c1, $c2, $end['connections'], $mid['client_pings']),
    );

    spy_reset();
    $ch = new Grpc\Channel($NORMAL, [
        'credentials' => Grpc\ChannelCredentials::createInsecure(),
        'force_new' => true,
        'grpc.keepalive_time_ms' => 150,
        'grpc.keepalive_timeout_ms' => 500,
    ]);
    $c1 = echo_call($ch);
    usleep(900_000);
    $mid = spy_stats()['normal'];
    $c2 = echo_call($ch);
    $end = spy_stats()['normal'];
    $ch->close();
    unset($ch);
    check(
        'multi-thread: permit_without_calls omitted defaults to no idle PINGs',
        $c1 === 0 && $c2 === 0 && $end['connections'] === 1 && $mid['client_pings'] === 0,
        sprintf('c1=%d c2=%d conns=%d idle_pings=%d', $c1, $c2, $end['connections'], $mid['client_pings']),
    );

    spy_reset();
    $ch = new Grpc\Channel($NORMAL, [
        'credentials' => Grpc\ChannelCredentials::createInsecure(),
        'force_new' => true,
        'grpc.keepalive_time_ms' => 150,
        'grpc.keepalive_timeout_ms' => 500,
        'grpc.keepalive_permit_without_calls' => -1,
    ]);
    $c1 = echo_call($ch);
    usleep(700_000);
    $mid = spy_stats()['normal'];
    $c2 = echo_call($ch);
    $end = spy_stats()['normal'];
    $ch->close();
    unset($ch);
    check(
        'multi-thread: permit_without_calls=-1 enables idle PINGs (nonzero int)',
        $c1 === 0 && $c2 === 0 && $end['connections'] === 1 && $mid['client_pings'] >= 2,
        sprintf('c1=%d c2=%d conns=%d idle_pings=%d', $c1, $c2, $end['connections'], $mid['client_pings']),
    );

    spy_reset();
    $ch = new Grpc\Channel($NORMAL, [
        'credentials' => Grpc\ChannelCredentials::createInsecure(),
        'force_new' => true,
        'grpc.keepalive_permit_without_calls' => 1,
    ]);
    $c1 = echo_call($ch);
    usleep(500_000);
    $mid = spy_stats()['normal'];
    $c2 = echo_call($ch);
    $end = spy_stats()['normal'];
    $ch->close();
    unset($ch);
    check(
        'multi-thread: permit_without_calls=1 without keepalive_time_ms sends 0 PINGs',
        $c1 === 0 && $c2 === 0 && $end['connections'] === 1 && $mid['client_pings'] === 0,
        sprintf('c1=%d c2=%d conns=%d idle_pings=%d', $c1, $c2, $end['connections'], $mid['client_pings']),
    );

    spy_reset();
    $ch = new Grpc\Channel($NORMAL, [
        'credentials' => Grpc\ChannelCredentials::createInsecure(),
        'force_new' => true,
        'grpc.keepalive_time_ms' => 150,
        'grpc.keepalive_timeout_ms' => 500,
        'grpc.keepalive_permit_without_calls' => 0,
    ]);
    $c1 = echo_call($ch, 'sleep:700');
    $end = spy_stats()['normal'];
    $ch->close();
    unset($ch);
    check(
        'multi-thread: permit_without_calls=0 still sends PINGs during an active call',
        $c1 === 0 && $end['connections'] === 1 && $end['client_pings'] >= 2,
        sprintf('c1=%d conns=%d pings=%d', $c1, $end['connections'], $end['client_pings']),
    );

    spy_reset();
    $ch = new Grpc\Channel($BLACKHOLE, [
        'credentials' => Grpc\ChannelCredentials::createInsecure(),
        'force_new' => true,
        'grpc.keepalive_time_ms' => 150,
        'grpc.keepalive_timeout_ms' => 150,
        'grpc.keepalive_permit_without_calls' => 1,
    ]);
    $c1 = echo_call($ch);
    usleep(700_000);
    $mid = spy_stats()['blackhole'];
    $c2 = echo_call($ch);
    $end = spy_stats()['blackhole'];
    $ch->close();
    unset($ch);
    check(
        'multi-thread: idle keepalive timeout closes dead connection and reconnects cleanly',
        $c1 === 0 && $c2 === 0 && $mid['client_pings'] >= 1 && $mid['dropped_ping_acks'] >= 1 && $end['connections'] === 2,
        sprintf(
            'c1=%d c2=%d idle_pings=%d dropped_acks=%d conns=%d',
            $c1,
            $c2,
            $mid['client_pings'],
            $mid['dropped_ping_acks'],
            $end['connections'],
        ),
    );

    $nonce = uniqid('ka-persist', true);
    $a = new Grpc\Channel($NORMAL, [
        'credentials' => Grpc\ChannelCredentials::createInsecure(),
        'grpc.probe_nonce' => $nonce,
        'grpc.keepalive_time_ms' => 150,
        'grpc.keepalive_permit_without_calls' => 0,
    ]);
    $b = new Grpc\Channel($NORMAL, [
        'credentials' => Grpc\ChannelCredentials::createInsecure(),
        'grpc.probe_nonce' => $nonce,
        'grpc.keepalive_time_ms' => 150,
        'grpc.keepalive_permit_without_calls' => 1,
    ]);
    $a->getConnectivityState(true);
    usleep(300_000);
    $sa = $a->getConnectivityState();
    $sb = $b->getConnectivityState();
    $a->close();
    $b->close();
    check(
        'multi-thread: persistent channels with permit_without_calls 0 vs 1 do not share transport',
        $sa === Grpc\CHANNEL_READY && $sb === Grpc\CHANNEL_IDLE,
        sprintf('a=%d b=%d', $sa, $sb),
    );
} else {
    spy_reset();
    $ch = new Grpc\Channel($NORMAL, [
        'credentials' => Grpc\ChannelCredentials::createInsecure(),
        'force_new' => true,
        'grpc.keepalive_time_ms' => 100,
        'grpc.keepalive_timeout_ms' => 100,
        'grpc.keepalive_permit_without_calls' => 1,
    ]);
    $c1 = echo_call($ch);
    usleep(600_000);
    $mid = spy_stats()['normal'];
    $c2 = echo_call($ch);
    $c3 = echo_call($ch);
    $end = spy_stats()['normal'];
    $ch->close();
    unset($ch);
    check(
        'current-thread: idle gap > (time_ms + timeout_ms) sends 0 background PINGs and next RPCs succeed',
        $c1 === 0 && $c2 === 0 && $c3 === 0 && $mid['client_pings'] === 0 && $end['connections'] === 1,
        sprintf('c1=%d c2=%d c3=%d idle_pings=%d conns=%d', $c1, $c2, $c3, $mid['client_pings'], $end['connections']),
    );

    spy_reset();
    $ch = new Grpc\Channel($NORMAL, [
        'credentials' => Grpc\ChannelCredentials::createInsecure(),
        'force_new' => true,
        'grpc.keepalive_time_ms' => 150,
        'grpc.keepalive_timeout_ms' => 500,
        'grpc.keepalive_permit_without_calls' => 0,
    ]);
    $c1 = echo_call($ch, 'sleep:700');
    $end = spy_stats()['normal'];
    $ch->close();
    unset($ch);
    check(
        'current-thread: active RPC still drives HTTP/2 keepalive PINGs',
        $c1 === 0 && $end['connections'] === 1 && $end['client_pings'] >= 2,
        sprintf('c1=%d conns=%d pings=%d', $c1, $end['connections'], $end['client_pings']),
    );

    $ch = new Grpc\Channel($NORMAL, [
        'credentials' => Grpc\ChannelCredentials::createInsecure(),
        'force_new' => true,
        'grpc.keepalive_time_ms' => 150,
        'grpc.keepalive_permit_without_calls' => '1',
    ]);
    $c1 = echo_call($ch);
    $ch->close();
    unset($ch);
    check('current-thread: string value for permit_without_calls does not break calls', $c1 === 0, "c1={$c1}");

    $nonce = uniqid('ka-persist-ct', true);
    $a = new Grpc\Channel($NORMAL, [
        'credentials' => Grpc\ChannelCredentials::createInsecure(),
        'grpc.probe_nonce' => $nonce,
        'grpc.keepalive_time_ms' => 150,
        'grpc.keepalive_permit_without_calls' => 0,
    ]);
    $b = new Grpc\Channel($NORMAL, [
        'credentials' => Grpc\ChannelCredentials::createInsecure(),
        'grpc.probe_nonce' => $nonce,
        'grpc.keepalive_time_ms' => 150,
        'grpc.keepalive_permit_without_calls' => 1,
    ]);
    $a->getConnectivityState(true);
    usleep(300_000);
    $sa = $a->getConnectivityState();
    $sb = $b->getConnectivityState();
    $a->close();
    $b->close();
    check(
        'current-thread: persistent channels with permit_without_calls 0 vs 1 do not share transport',
        $sa === Grpc\CHANNEL_READY && $sb === Grpc\CHANNEL_IDLE,
        sprintf('a=%d b=%d', $sa, $sb),
    );
}

echo "\n=== {$passed}/{$tests} tests passed ===\n";
exit($passed === $tests ? 0 : 1);

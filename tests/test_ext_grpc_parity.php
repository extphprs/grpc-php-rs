<?php
/**
 * ext-grpc parity ledger — every known behavioral divergence from the official
 * C extension, each proven by running the same code under both extensions
 * (see git history / audit of 2026-08-11 against pecl grpc 1.83.0).
 *
 * Each case declares:
 *   expected — what official ext-grpc observably does (the target)
 *   current  — what we do today (the documented divergence)
 *   fixed    — false while the divergence exists; flip to true when fixing it
 *
 * Semantics (strict-xfail):
 *   fixed=true  → observed must equal expected (regression check)
 *   fixed=false → observed must equal current; if it equals expected instead,
 *                 this test FAILS telling you to flip fixed=true, so the
 *                 ledger can never silently rot.
 *
 * All tests pass ⇔ every fixed case matches ext-grpc AND every open case
 * still behaves exactly as documented.
 *
 * Run:
 *   # Terminal 1: cargo run --manifest-path tests/server/Cargo.toml
 *   # Terminal 2: php tests/test_ext_grpc_parity.php
 */
declare(strict_types=1);

$TARGET = getenv('GRPC_TARGET') ?: 'localhost:50051';
const ECHO_M = '/grpc.testing.TestService/Echo';

function ep(string $d): string { return "\x0a" . chr(strlen($d)) . $d; }
function chan(): Grpc\Channel {
    global $TARGET;
    return new Grpc\Channel($TARGET, ['credentials' => Grpc\ChannelCredentials::createInsecure()]);
}
function dl3(): Grpc\Timeval { return Grpc\Timeval::now()->add(new Grpc\Timeval(3_000_000)); }
function fullBatch(): array {
    return [Grpc\OP_SEND_INITIAL_METADATA=>[], Grpc\OP_SEND_MESSAGE=>['message'=>ep('hi')],
        Grpc\OP_SEND_CLOSE_FROM_CLIENT=>true, Grpc\OP_RECV_INITIAL_METADATA=>true,
        Grpc\OP_RECV_MESSAGE=>true, Grpc\OP_RECV_STATUS_ON_CLIENT=>true];
}
/** Run $fn, normalizing exceptions to their class name. */
function obs(callable $fn): string {
    try { return (string)$fn(); }
    catch (Throwable $e) { return get_class($e); }
}

$cases = [];
function ledger(string $id, bool $fixed, string $expected, string $current, callable $fn): void {
    global $cases;
    $cases[] = compact('id', 'fixed', 'expected', 'current', 'fn');
}

// ═════════════════════════ Call / startBatch layer ═════════════════════════

ledger('send-op-result-booleans', true, 'md=true msg=true close=true', 'md=NULL msg=NULL close=NULL', function () {
    $call = new Grpc\Call(chan(), ECHO_M, dl3());
    $r = $call->startBatch([Grpc\OP_SEND_INITIAL_METADATA=>[], Grpc\OP_SEND_MESSAGE=>['message'=>ep('hi')], Grpc\OP_SEND_CLOSE_FROM_CLIENT=>true]);
    $out = sprintf('md=%s msg=%s close=%s', var_export($r->send_metadata ?? null, true),
        var_export($r->send_message ?? null, true), var_export($r->send_close ?? null, true));
    $call->startBatch([Grpc\OP_RECV_INITIAL_METADATA=>true, Grpc\OP_RECV_MESSAGE=>true, Grpc\OP_RECV_STATUS_ON_CLIENT=>true]);
    return $out;
});

ledger('success-trailers-clean-split', true, 'keys=', 'keys=grpc-status', function () {
    $call = new Grpc\Call(chan(), ECHO_M, dl3());
    $call->startBatch([Grpc\OP_SEND_INITIAL_METADATA=>[], Grpc\OP_SEND_MESSAGE=>['message'=>ep('hi')], Grpc\OP_SEND_CLOSE_FROM_CLIENT=>true]);
    $s = $call->startBatch([Grpc\OP_RECV_INITIAL_METADATA=>true, Grpc\OP_RECV_MESSAGE=>true, Grpc\OP_RECV_STATUS_ON_CLIENT=>true]);
    $k = array_keys((array)$s->status->metadata);
    sort($k);
    return 'keys=' . implode(',', $k);
});

ledger('recv-after-done-errors', true, 'LogicException', 'code=0', function () {
    $call = new Grpc\Call(chan(), ECHO_M, dl3());
    $call->startBatch(fullBatch());
    return obs(function () use ($call) {
        $s = $call->startBatch([Grpc\OP_RECV_STATUS_ON_CLIENT=>true]);
        return 'code=' . $s->status->code;
    });
});

ledger('initial-md-transport-headers-stripped', true, 'ct=0 gs=0 bin=1', 'ct=1 gs=1 bin=1', function () {
    $call = new Grpc\Call(chan(), ECHO_M, dl3());
    $r = $call->startBatch(fullBatch());
    $md = (array)$r->metadata;
    // bin=1 is the positive control: if metadata surfacing broke entirely,
    // ct=0 gs=0 would pass vacuously without it.
    return sprintf('ct=%d gs=%d bin=%d', (int)array_key_exists('content-type', $md),
        (int)array_key_exists('grpc-status', $md), (int)array_key_exists('x-test-binary-bin', $md));
});

ledger('unknown-op-rejected', true, 'InvalidArgumentException', 'accepted', function () {
    $call = new Grpc\Call(chan(), ECHO_M, dl3());
    return obs(function () use ($call) { $call->startBatch([999 => true]); return 'accepted'; });
});

ledger('bad-metadata-uppercase-key', true, 'InvalidArgumentException', 'accepted', function () {
    $call = new Grpc\Call(chan(), ECHO_M, dl3());
    return obs(function () use ($call) { $call->startBatch([Grpc\OP_SEND_INITIAL_METADATA => ['UPPER' => ['v']]]); return 'accepted'; });
});

ledger('bad-metadata-plain-string-value', true, 'InvalidArgumentException', 'accepted', function () {
    $call = new Grpc\Call(chan(), ECHO_M, dl3());
    return obs(function () use ($call) { $call->startBatch([Grpc\OP_SEND_INITIAL_METADATA => ['k' => 'plain']]); return 'accepted'; });
});

ledger('bad-metadata-int-key', true, 'InvalidArgumentException', 'accepted', function () {
    $call = new Grpc\Call(chan(), ECHO_M, dl3());
    return obs(function () use ($call) { $call->startBatch([Grpc\OP_SEND_INITIAL_METADATA => [1 => ['v']]]); return 'accepted'; });
});

ledger('send-message-bare-string-rejected', true, 'InvalidArgumentException', 'accepted', function () {
    $call = new Grpc\Call(chan(), ECHO_M, dl3());
    return obs(function () use ($call) {
        $call->startBatch([Grpc\OP_SEND_INITIAL_METADATA=>[], Grpc\OP_SEND_MESSAGE=>ep('hi'),
            Grpc\OP_SEND_CLOSE_FROM_CLIENT=>true, Grpc\OP_RECV_MESSAGE=>true, Grpc\OP_RECV_STATUS_ON_CLIENT=>true]);
        return 'accepted';
    });
});

ledger('send-message-non-string-rejected', true, 'InvalidArgumentException', 'accepted', function () {
    $call = new Grpc\Call(chan(), ECHO_M, dl3());
    return obs(function () use ($call) { $call->startBatch([Grpc\OP_SEND_MESSAGE => ['message' => 0]]); return 'accepted'; });
});

// Intentional divergence: ext-grpc 1.83 HANGS FOREVER on a non-int flags
// value (reproduced 2026-08-11; its C source intends
// InvalidArgumentException). We throw the documented exception instead.
// Never emulate the hang.
ledger('flags-bad-type-no-hang', true, 'InvalidArgumentException', 'InvalidArgumentException', function () {
    $call = new Grpc\Call(chan(), ECHO_M, dl3());
    return obs(function () use ($call) {
        $call->startBatch([Grpc\OP_SEND_INITIAL_METADATA=>[], Grpc\OP_SEND_MESSAGE=>['message'=>ep('hi'), 'flags'=>'bad'],
            Grpc\OP_SEND_CLOSE_FROM_CLIENT=>true, Grpc\OP_RECV_MESSAGE=>true, Grpc\OP_RECV_STATUS_ON_CLIENT=>true]);
        return 'accepted';
    });
});

ledger('closed-channel-batch-rejected', true, 'RuntimeException', 'code=0', function () {
    $c = chan();
    $call = new Grpc\Call($c, ECHO_M, dl3());
    $c->close();
    return obs(function () use ($call) { $r = $call->startBatch(fullBatch()); return 'code=' . $r->status->code; });
});

ledger('ctor-closed-channel-exception-class', true, 'InvalidArgumentException', 'Exception', function () {
    $c = chan();
    $c->close();
    return obs(function () use ($c) { new Grpc\Call($c, ECHO_M, dl3()); return 'accepted'; });
});

ledger('getpeer-transport-format', true, 'transport-peer', 'target-string', function () {
    $call = new Grpc\Call(chan(), ECHO_M, dl3());
    $call->startBatch(fullBatch());
    $p = $call->getPeer();
    return (str_starts_with($p, 'ipv4:') || str_starts_with($p, 'ipv6:')) ? 'transport-peer' : 'target-string';
});

ledger('host-override-not-in-getpeer', true, 'peer', 'override-leaked', function () {
    $call = new Grpc\Call(chan(), ECHO_M, dl3(), 'override.example.com');
    $call->startBatch(fullBatch());
    return $call->getPeer() === 'override.example.com' ? 'override-leaked' : 'peer';
});

ledger('double-send-initial-md-rejected', true, 'LogicException', 'accepted', function () {
    $call = new Grpc\Call(chan(), ECHO_M, dl3());
    $call->startBatch([Grpc\OP_SEND_INITIAL_METADATA => []]);
    return obs(function () use ($call) { $call->startBatch([Grpc\OP_SEND_INITIAL_METADATA => ['k'=>['v']]]); return 'accepted'; });
});

ledger('call-channel-property', false, 'true', 'false', function () {
    $call = new Grpc\Call(chan(), ECHO_M, dl3());
    return var_export(property_exists($call, 'channel'), true);
});

ledger('status-property-order', true, 'metadata,code,details', 'code,details,metadata', function () {
    $call = new Grpc\Call(chan(), ECHO_M, dl3());
    $r = $call->startBatch(fullBatch());
    return implode(',', array_keys((array)$r->status));
});

// ══════════════════ Channel / Credentials / Timeval layer ══════════════════

ledger('connectivity-state-transitions', true, 'state=2', 'state=0', function () {
    global $TARGET;
    // Unique channel arg => fresh persistent-registry entry: the case must
    // prove try_to_connect drives IDLE->READY itself, not inherit READY from
    // the shared channel earlier cases already used for RPCs.
    $ch = new Grpc\Channel($TARGET, ['credentials' => Grpc\ChannelCredentials::createInsecure(),
        'grpc.probe_nonce' => uniqid('conn', true)]);
    if ($ch->getConnectivityState() !== 0) return 'not-idle-at-start';
    $ch->getConnectivityState(true);
    usleep(500_000);
    return 'state=' . $ch->getConnectivityState();
});

ledger('watch-connectivity-honors-deadline', true, 'deadline-false', 'immediate-true', function () {
    $ch = chan();
    $cur = $ch->getConnectivityState();
    $t0 = microtime(true);
    $r = $ch->watchConnectivityState($cur, Grpc\Timeval::now()->add(new Grpc\Timeval(300_000)));
    $elapsed = microtime(true) - $t0;
    if (!$r && $elapsed >= 0.25 && $elapsed < 1.0) return 'deadline-false';
    if ($r && $elapsed < 0.05) return 'immediate-true';
    return sprintf('other(r=%s,%.2fs)', var_export($r, true), $elapsed);
});

ledger('invalid-credentials-rejected', true, 'InvalidArgumentException', 'constructed', function () {
    global $TARGET;
    return obs(function () use ($TARGET) {
        new Grpc\Channel($TARGET, ['credentials' => new Grpc\Timeval(100)]);
        return 'constructed';
    });
});

ledger('persistent-channel-shared', true, 'a=2 b=2', 'a=0 b=0', function () {
    global $TARGET;
    // Same fresh key for both objects: b must observe a's connect attempt,
    // not pre-warmed state from earlier cases.
    $nonce = uniqid('shared', true);
    $args = ['credentials' => Grpc\ChannelCredentials::createInsecure(), 'grpc.probe_nonce' => $nonce];
    $a = new Grpc\Channel($TARGET, $args);
    $b = new Grpc\Channel($TARGET, $args);
    if ($b->getConnectivityState() !== 0) return 'not-idle-at-start';
    $a->getConnectivityState(true);
    usleep(400_000);
    return sprintf('a=%d b=%d', $a->getConnectivityState(), $b->getConnectivityState());
});

ledger('channel-args-bool-rejected', true, 'InvalidArgumentException', 'accepted', function () {
    global $TARGET;
    return obs(function () use ($TARGET) {
        new Grpc\Channel($TARGET, ['credentials' => null, 'grpc.enable_retries' => true]);
        return 'accepted';
    });
});

ledger('call-error-constants', true, 'if=9 tmo=8 aa=-', 'if=8 tmo=- aa=4', function () {
    $v = fn(string $c) => defined($c) ? (string)constant($c) : '-';
    return sprintf('if=%s tmo=%s aa=%s',
        $v('Grpc\CALL_ERROR_INVALID_FLAGS'),
        $v('Grpc\CALL_ERROR_TOO_MANY_OPERATIONS'),
        $v('Grpc\CALL_ERROR_ALREADY_ACCEPTED'));
});

ledger('closed-channel-exception-class', true, 'RuntimeException', 'Exception', function () {
    $c = chan();
    $c->close();
    return obs(function () use ($c) { $c->getConnectivityState(); return 'ok'; });
});

ledger('connectivity-state-int-arg-rejected', true, 'InvalidArgumentException', 'accepted', function () {
    $c = chan();
    return obs(function () use ($c) { $c->getConnectivityState(123); return 'accepted'; });
});

ledger('timeval-float-ctor-coerced', true, 'ok', 'Exception', function () {
    return obs(function () { new Grpc\Timeval(2.5e6); return 'ok'; });
});

ledger('timeval-sleepuntil-exists', true, 'true', 'false', function () {
    return var_export(method_exists('Grpc\Timeval', 'sleepUntil'), true);
});

ledger('timeval-infinity-saturation', true, 'compare=0', 'compare=1', function () {
    $inf = Grpc\Timeval::infFuture();
    return 'compare=' . Grpc\Timeval::compare($inf, $inf->subtract(new Grpc\Timeval(1000)));
});

ledger('channelcredentials-createxds-exists', false, 'true', 'false', function () {
    return var_export(method_exists('Grpc\ChannelCredentials', 'createXds'), true);
});

ledger('server-class-exists', false, 'true', 'false', function () {
    return var_export(class_exists('Grpc\Server'), true);
});

ledger('fork-support-ini-registered', true, 'string', 'false', function () {
    $v = ini_get('grpc.enable_fork_support');
    return $v === false ? 'false' : 'string';
});

ledger('callcreds-plugin-not-invoked-on-plaintext', false, 'not-invoked', 'invoked-with-string', function () {
    $call = new Grpc\Call(chan(), '/grpc.testing.TestService/EmptyResponse', dl3());
    $seen = 'not-invoked';
    $call->setCredentials(Grpc\CallCredentials::createFromPlugin(function ($c) use (&$seen) {
        $seen = is_object($c) ? 'invoked-with-object' : 'invoked-with-' . gettype($c);
        return [];
    }));
    try {
        $call->startBatch([Grpc\OP_SEND_INITIAL_METADATA => [], Grpc\OP_SEND_MESSAGE => ['message' => ep('x')],
            Grpc\OP_SEND_CLOSE_FROM_CLIENT => true, Grpc\OP_RECV_INITIAL_METADATA => true,
            Grpc\OP_RECV_MESSAGE => true, Grpc\OP_RECV_STATUS_ON_CLIENT => true]);
    } catch (Throwable $e) { /* result via $seen */ }
    return $seen;
});

ledger('timeval-methods-no-return-types', true, 'false', 'true', function () {
    return var_export((new ReflectionMethod('Grpc\Timeval', 'add'))->hasReturnType(), true);
});

// ═════════════ Wire-level cases (metadata-echo + TLS harness) ══════════════
// Proven 2026-08-12 via EchoMetadata (echoes request metadata + :authority as
// "key:hex,hex" lines) and the TLS listener on :50052 (CA: tests/server/tls).

$TLS_TARGET = str_replace('50051', '50052', $TARGET);
$CA_PEM = file_get_contents(__DIR__ . '/server/tls/ca.crt');
if ($CA_PEM === false || $CA_PEM === '') {
    fwrite(STDERR, "FATAL: tests/server/tls/ca.crt missing — TLS ledger cases cannot run\n");
    exit(1);
}

function decode_body(?string $w): string {
    if ($w === null || $w === '') return '';
    $len = 0; $shift = 0; $i = 1;
    while (true) { $b = ord($w[$i]); $len |= ($b & 0x7f) << $shift; $i++; if (!($b & 0x80)) break; $shift += 7; }
    return substr($w, $i, $len);
}

/** Run EchoMetadata with $md; return "key:hex" lines for the given prefixes. */
function md_echo(Grpc\Channel $ch, array $md, array $prefixes, ?Grpc\CallCredentials $cc = null): string {
    $call = new Grpc\Call($ch, '/grpc.testing.TestService/EchoMetadata', dl3());
    if ($cc !== null) $call->setCredentials($cc);
    $r = $call->startBatch([
        Grpc\OP_SEND_INITIAL_METADATA => $md, Grpc\OP_SEND_MESSAGE => ['message' => ep('x')],
        Grpc\OP_SEND_CLOSE_FROM_CLIENT => true, Grpc\OP_RECV_INITIAL_METADATA => true,
        Grpc\OP_RECV_MESSAGE => true, Grpc\OP_RECV_STATUS_ON_CLIENT => true,
    ]);
    if ($r->status->code !== 0) return "status={$r->status->code}";
    $keep = array_filter(explode("\n", decode_body($r->message)),
        fn($l) => array_any($prefixes, fn($p) => str_starts_with($l, $p)));
    sort($keep);
    return implode(' | ', $keep) ?: '(none)';
}
function tls_chan(): Grpc\Channel {
    global $TLS_TARGET, $CA_PEM;
    return new Grpc\Channel($TLS_TARGET, ['credentials' => Grpc\ChannelCredentials::createSsl($CA_PEM)]);
}

ledger('send-metadata-multi-value', false, 'x-multi:7631,7632', 'x-multi:7632', function () {
    return md_echo(chan(), ['x-multi' => ['v1', 'v2']], ['x-multi']);
});

ledger('send-bin-metadata', false, 'x-probe-bin:00ff10', '(none)', function () {
    return md_echo(chan(), ['x-probe-bin' => ["\x00\xff\x10"]], ['x-probe-bin']);
});

ledger('channel-default-authority', false, 'x-seen-authority:custom.example.com', 'x-seen-authority:(target)', function () {
    global $TARGET;
    $ch = new Grpc\Channel($TARGET, [
        'credentials' => Grpc\ChannelCredentials::createInsecure(),
        'grpc.default_authority' => 'custom.example.com',
    ]);
    $line = md_echo($ch, [], ['x-seen-authority']);
    $auth = hex2bin(explode(':', $line, 2)[1] ?? '') ?: '?';
    return 'x-seen-authority:' . ($auth === $TARGET ? '(target)' : $auth);
});

ledger('host-override-sets-authority', false, 'x-seen-authority:override.example.com', 'x-seen-authority:(target)', function () {
    global $TARGET;
    $ch = chan();
    $call = new Grpc\Call($ch, '/grpc.testing.TestService/EchoMetadata', dl3(), 'override.example.com');
    $r = $call->startBatch([
        Grpc\OP_SEND_INITIAL_METADATA => [], Grpc\OP_SEND_MESSAGE => ['message' => ep('x')],
        Grpc\OP_SEND_CLOSE_FROM_CLIENT => true, Grpc\OP_RECV_INITIAL_METADATA => true,
        Grpc\OP_RECV_MESSAGE => true, Grpc\OP_RECV_STATUS_ON_CLIENT => true,
    ]);
    foreach (explode("\n", decode_body($r->message)) as $l) {
        if (str_starts_with($l, 'x-seen-authority')) {
            $auth = hex2bin(explode(':', $l, 2)[1]) ?: '?';
            return 'x-seen-authority:' . ($auth === $TARGET ? '(target)' : $auth);
        }
    }
    return '(none)';
});

ledger('callcreds-plugin-context-object', false, 'object;keys=service_url+method_name', 'string', function () {
    $cc = Grpc\CallCredentials::createFromPlugin(function ($ctx) {
        $desc = is_object($ctx)
            ? 'object;keys=' . implode('+', array_keys((array)$ctx))
            : gettype($ctx);
        return ['x-parg' => [$desc]];
    });
    $line = md_echo(tls_chan(), [], ['x-parg'], $cc);
    if (!str_starts_with($line, 'x-parg:')) return $line;
    return (string)hex2bin(explode(',', explode(':', $line, 2)[1])[0]);
});

// ext-grpc 1.83's own composite is broken (observed: second plugin's metadata
// sent twice, first dropped). The target here is the documented contract —
// both plugins contribute — which neither implementation meets today.
ledger('callcreds-composite-both-plugins', false, 'x-p1:6f6e65 | x-p2:74776f', 'x-p1:6f6e65', function () {
    $cc1 = Grpc\CallCredentials::createFromPlugin(fn($c) => ['x-p1' => ['one']]);
    $cc2 = Grpc\CallCredentials::createFromPlugin(fn($c) => ['x-p2' => ['two']]);
    return md_echo(tls_chan(), [], ['x-p'], Grpc\CallCredentials::createComposite($cc1, $cc2));
});

ledger('callcreds-plugin-bad-return-fails', false, 'ctl=0 bad=14', 'ctl=0 bad=0', function () {
    // Control first: a GOOD plugin must succeed on the same TLS channel, so
    // "bad=14" can never be satisfied by the TLS harness simply being down.
    $run = function (Grpc\CallCredentials $cc): int {
        $call = new Grpc\Call(tls_chan(), '/grpc.testing.TestService/Echo', dl3());
        $call->setCredentials($cc);
        $r = $call->startBatch([
            Grpc\OP_SEND_INITIAL_METADATA => [], Grpc\OP_SEND_MESSAGE => ['message' => ep('x')],
            Grpc\OP_SEND_CLOSE_FROM_CLIENT => true, Grpc\OP_RECV_INITIAL_METADATA => true,
            Grpc\OP_RECV_MESSAGE => true, Grpc\OP_RECV_STATUS_ON_CLIENT => true,
        ]);
        return $r->status->code;
    };
    $ctl = $run(Grpc\CallCredentials::createFromPlugin(fn($c) => []));
    $bad = $run(Grpc\CallCredentials::createFromPlugin(fn($c) => 'not an array'));
    return sprintf('ctl=%d bad=%d', $ctl, $bad);
});

// Intentional divergence: setDefaultRootsPem set BEFORE createSsl() works
// here (code=0); observed ext-grpc 1.83 fails the handshake (code=14) even in
// this order. Our behavior is the one google-cloud's BaseStub relies on.
ledger('roots-pem-late-creds-work', true, 'code=0', 'code=0', function () {
    global $CA_PEM;
    Grpc\ChannelCredentials::setDefaultRootsPem($CA_PEM);
    // NOTE: default-roots state is process-global; reset at the end so later
    // TLS cases can't inherit the test CA and pass for the wrong reason.
    $late = Grpc\ChannelCredentials::createSsl();
    global $TLS_TARGET;
    $ch = new Grpc\Channel($TLS_TARGET, ['credentials' => $late]);
    $call = new Grpc\Call($ch, '/grpc.testing.TestService/Echo', dl3());
    $r = $call->startBatch([
        Grpc\OP_SEND_INITIAL_METADATA => [], Grpc\OP_SEND_MESSAGE => ['message' => ep('x')],
        Grpc\OP_SEND_CLOSE_FROM_CLIENT => true, Grpc\OP_RECV_INITIAL_METADATA => true,
        Grpc\OP_RECV_MESSAGE => true, Grpc\OP_RECV_STATUS_ON_CLIENT => true,
    ]);
    return 'code=' . $r->status->code;
});


// ═════════ Code-review findings, each verified by dual-run (2026-08-12) ═════
// Refuted and NOT listed: post-status RECV_MESSAGE returning null (ext-grpc
// blocks forever there; our LogicException is defensible), and
// watchConnectivityState(infFuture) "hanging" (ext-grpc blocks identically).

ledger('stream-status-midstream-no-deadlock', true, 'code=0 msg=present', 'code=0 msg=present', function () {
    // Asking for a message + final status mid-stream must not deadlock when
    // the server has more than STREAM_MSG_BUFFER messages queued.
    $call = new Grpc\Call(chan(), '/grpc.testing.TestService/StreamEcho', dl3());
    $call->startBatch([Grpc\OP_SEND_INITIAL_METADATA=>[], Grpc\OP_SEND_MESSAGE=>['message'=>ep('repeat:100')],
        Grpc\OP_SEND_CLOSE_FROM_CLIENT=>true]);
    $r = $call->startBatch([Grpc\OP_RECV_MESSAGE=>true, Grpc\OP_RECV_STATUS_ON_CLIENT=>true]);
    return sprintf('code=%d msg=%s', $r->status->code, $r->message === null ? 'null' : 'present');
});

ledger('send-metadata-with-message-same-batch', false, 'x-f2a:76', '(none)', function () {
    $call = new Grpc\Call(chan(), '/grpc.testing.TestService/EchoMetadata', dl3());
    $call->startBatch([Grpc\OP_SEND_INITIAL_METADATA=>['x-f2a'=>['v']], Grpc\OP_SEND_MESSAGE=>['message'=>ep('x')]]);
    $call->startBatch([Grpc\OP_SEND_CLOSE_FROM_CLIENT=>true]);
    $r = $call->startBatch([Grpc\OP_RECV_INITIAL_METADATA=>true, Grpc\OP_RECV_MESSAGE=>true, Grpc\OP_RECV_STATUS_ON_CLIENT=>true]);
    if ($r->status->code !== 0) return "status={$r->status->code}";
    $k = array_filter(explode("\n", decode_body($r->message)), fn($l) => str_starts_with($l, 'x-f2a'));
    return implode(' | ', $k) ?: '(none)';
});

ledger('send-metadata-then-message-batch', false, 'x-f2b:76', '(none)', function () {
    $call = new Grpc\Call(chan(), '/grpc.testing.TestService/EchoMetadata', dl3());
    $call->startBatch([Grpc\OP_SEND_INITIAL_METADATA=>['x-f2b'=>['v']]]);
    $call->startBatch([Grpc\OP_SEND_MESSAGE=>['message'=>ep('x')], Grpc\OP_SEND_CLOSE_FROM_CLIENT=>true]);
    $r = $call->startBatch([Grpc\OP_RECV_INITIAL_METADATA=>true, Grpc\OP_RECV_MESSAGE=>true, Grpc\OP_RECV_STATUS_ON_CLIENT=>true]);
    if ($r->status->code !== 0) return "status={$r->status->code}";
    $k = array_filter(explode("\n", decode_body($r->message)), fn($l) => str_starts_with($l, 'x-f2b'));
    return implode(' | ', $k) ?: '(none)';
});

// ext-grpc rejects the illegal value with status 13 rather than corrupting it;
// we lossy-decode non-UTF-8 bytes to U+FFFD and silently drop control bytes.
ledger('send-metadata-raw-bytes-not-corrupted', false, 'status=13', 'x-f3raw:6869efbfbdefbfbd', function () {
    $call = new Grpc\Call(chan(), '/grpc.testing.TestService/EchoMetadata', dl3());
    try {
        $r = $call->startBatch([Grpc\OP_SEND_INITIAL_METADATA=>['x-f3raw'=>["hi\xff\xfe"], 'x-f3ctl'=>["tok\nnl"]],
            Grpc\OP_SEND_MESSAGE=>['message'=>ep('x')], Grpc\OP_SEND_CLOSE_FROM_CLIENT=>true,
            Grpc\OP_RECV_INITIAL_METADATA=>true, Grpc\OP_RECV_MESSAGE=>true, Grpc\OP_RECV_STATUS_ON_CLIENT=>true]);
    } catch (Throwable $e) { return get_class($e); }
    if ($r->status->code !== 0) return "status={$r->status->code}";
    $k = array_filter(explode("\n", decode_body($r->message)), fn($l) => str_starts_with($l, 'x-f3'));
    sort($k);
    return implode(' | ', $k) ?: '(none)';
});

ledger('infpast-deadline-fails-immediately', true, 'code=4', 'code=0', function () {
    $call = new Grpc\Call(chan(), ECHO_M, Grpc\Timeval::infPast());
    $r = $call->startBatch(fullBatch());
    return 'code=' . $r->status->code;
});

ledger('timeval-zero-is-absolute', false, 'code=4', 'code=0', function () {
    $d = Grpc\Timeval::zero()->add(new Grpc\Timeval(5_000_000));
    $call = new Grpc\Call(chan(), '/grpc.testing.TestService/SlowEcho', $d);
    $r = $call->startBatch(fullBatch());
    return 'code=' . $r->status->code;
});

ledger('sleepuntil-honors-span', false, 'slept', 'instant', function () {
    $t0 = microtime(true);
    (new Grpc\Timeval(400_000))->sleepUntil();
    return (microtime(true) - $t0) >= 0.3 ? 'slept' : 'instant';
});

ledger('plugin-invoked-once-per-call', false, '1', '2', function () {
    $n = 0;
    $cc = Grpc\CallCredentials::createFromPlugin(function ($c) use (&$n) { $n++; return []; });
    $call = new Grpc\Call(chan(), '/grpc.testing.TestService/EchoMetadata', dl3());
    $call->setCredentials($cc);
    $call->startBatch([Grpc\OP_SEND_INITIAL_METADATA=>[]]);
    $call->startBatch([Grpc\OP_SEND_MESSAGE=>['message'=>ep('x')]]);
    $call->startBatch([Grpc\OP_SEND_CLOSE_FROM_CLIENT=>true]);
    $call->startBatch([Grpc\OP_RECV_INITIAL_METADATA=>true, Grpc\OP_RECV_MESSAGE=>true, Grpc\OP_RECV_STATUS_ON_CLIENT=>true]);
    return (string)$n;
});

ledger('getpeer-no-io-before-connect', false, 'target-ish', 'fabricated-ip', function () {
    // ext-grpc reports the transport peer with zero I/O; we resolve DNS on the
    // PHP thread and invent an address for a call that never connected.
    $call = new Grpc\Call(chan(), ECHO_M, dl3());
    $p = $call->getPeer();
    return (str_starts_with($p, 'ipv4:') || str_starts_with($p, 'ipv6:')) ? 'fabricated-ip' : 'target-ish';
});

ledger('server-side-op-logic-exception', false, 'LogicException(3)', 'InvalidArgumentException(1)', function () {
    $call = new Grpc\Call(chan(), ECHO_M, dl3());
    try { $call->startBatch([Grpc\OP_RECV_CLOSE_ON_SERVER => true]); return 'accepted'; }
    catch (Throwable $e) { return get_class($e) . '(' . $e->getCode() . ')'; }
});

ledger('string-batch-key-invalid-argument', false, 'InvalidArgumentException(1)', 'Exception(0)', function () {
    $call = new Grpc\Call(chan(), ECHO_M, dl3());
    try { $call->startBatch(['foo' => true]); return 'accepted'; }
    catch (Throwable $e) { return get_class($e) . '(' . $e->getCode() . ')'; }
});

// Weak mode is what real client libraries use. The probes live in a separate
// non-strict file: strict_types here would apply to the closures' call sites
// and measure the wrong mode entirely.
require __DIR__ . '/parity_weak_probes.php';
ledger('weak-mode-coercion', true, 'int=ok null=ok str=ok',
    'int=throw:InvalidArgumentException null=throw:InvalidArgumentException str=throw:InvalidArgumentException',
    fn() => weak_mode_probes(chan()));

ledger('wrong-type-args-invalid-argument', true, 'all-InvalidArgumentException', 'TypeError', function () {
    $ch = chan();
    $tv = new Grpc\Timeval(1000);
    $call = new Grpc\Call($ch, ECHO_M, $tv);
    $ssl = Grpc\ChannelCredentials::createSsl();
    $cc = Grpc\CallCredentials::createFromPlugin(fn($u) => []);
    $bad = [
        fn() => new Grpc\Channel(42, 42),
        fn() => $ch->watchConnectivityState('x', $tv),
        fn() => new Grpc\Call(42, ECHO_M, $tv),
        fn() => $call->startBatch('x'),
        fn() => $call->setCredentials(null),
        fn() => Grpc\ChannelCredentials::createSsl([]),
        fn() => Grpc\ChannelCredentials::createComposite(42, $cc),
        fn() => Grpc\ChannelCredentials::createComposite($ssl, 42),
        fn() => Grpc\ChannelCredentials::setDefaultRootsPem([]),
        fn() => Grpc\CallCredentials::createFromPlugin(42),
        fn() => Grpc\CallCredentials::createComposite(42, $cc),
        fn() => $tv->add('x'),
        fn() => $tv->subtract('x'),
        fn() => Grpc\Timeval::compare('x', $tv),
        fn() => Grpc\Timeval::similar('x', $tv, $tv),
    ];
    foreach ($bad as $i => $fn) {
        $got = obs($fn);
        if ($got !== 'InvalidArgumentException') return "case{$i}={$got}";
    }
    return 'all-InvalidArgumentException';
});

// This file declares strict_types, and ext-grpc's zend_parse_parameters honors
// it: scalars are not coerced here (they are in weak mode — see
// weak_scalar_probes in parity_weak_probes.php).
ledger('strict-mode-scalars-rejected', true, 'all-InvalidArgumentException', 'ok', function () {
    $ch = chan();
    $tv = new Grpc\Timeval(1000);
    $bad = [
        fn() => Grpc\ChannelCredentials::createSsl(42),
        fn() => Grpc\ChannelCredentials::setDefaultRootsPem(42),
        fn() => new Grpc\Channel(42, []),
        fn() => new Grpc\Call($ch, 42, $tv),
        fn() => new Grpc\Call($ch, ECHO_M, $tv, 42),
        fn() => $ch->watchConnectivityState('1', $tv),
        fn() => $ch->getConnectivityState(1),
        fn() => new Grpc\Timeval('1000'),
    ];
    foreach ($bad as $i => $fn) {
        $got = obs($fn);
        if ($got !== 'InvalidArgumentException') return "case{$i}={$got}";
    }
    return 'all-InvalidArgumentException';
});

ledger('weak-mode-scalars-coerced', true, 'all-ok', 'case1=InvalidArgumentException',
    fn() => weak_scalar_probes(chan()));

ledger('argument-error-messages', true, 'all-match', 'case1', function () {
    $ch = chan();
    $tv = new Grpc\Timeval(1000);
    $call = new Grpc\Call($ch, ECHO_M, $tv);
    $cc = Grpc\CallCredentials::createFromPlugin(fn($u) => []);
    $expect = [
        'Channel expects a string and an array' => fn() => new Grpc\Channel([], []),
        'getConnectivityState expects a bool' => fn() => $ch->getConnectivityState([]),
        'watchConnectivityState expects 1 long 1 timeval' => fn() => $ch->watchConnectivityState([], $tv),
        'Call expects a Channel, a String, a Timeval and an optional String' => fn() => new Grpc\Call(42, ECHO_M, $tv),
        'start_batch expects an array' => fn() => $call->startBatch('x'),
        'setCredentials expects 1 CallCredentials' => fn() => $call->setCredentials(null),
        'createSsl expects 3 optional strings' => fn() => Grpc\ChannelCredentials::createSsl([]),
        'createComposite expects 2 Credentials' => fn() => Grpc\ChannelCredentials::createComposite(42, $cc),
        'setDefaultRootsPem expects 1 string' => fn() => Grpc\ChannelCredentials::setDefaultRootsPem([]),
        'createFromPlugin expects 1 callback' => fn() => Grpc\CallCredentials::createFromPlugin(42),
        'createComposite expects 2 CallCredentials' => fn() => Grpc\CallCredentials::createComposite(42, $cc),
        'Timeval expects a long or double' => fn() => new Grpc\Timeval([]),
        'add expects a Timeval' => fn() => $tv->add('x'),
        'subtract expects a Timeval' => fn() => $tv->subtract('x'),
        'compare expects two Timevals' => fn() => Grpc\Timeval::compare('x', $tv),
        // ext-grpc's similar() really does call itself "compare".
        'compare expects three Timevals' => fn() => Grpc\Timeval::similar('x', $tv, $tv),
    ];
    foreach ($expect as $message => $fn) {
        try { $fn(); return "no exception for \"{$message}\""; }
        catch (InvalidArgumentException $e) {
            if ($e->getMessage() !== $message || $e->getCode() !== 1) {
                return "expected \"{$message}\", got \"{$e->getMessage()}\" code {$e->getCode()}";
            }
        }
    }
    return 'all-match';
});

// Issue #20: gRPC name syntax (https://github.com/grpc/grpc/blob/master/doc/naming.md).
ledger('name-syntax-targets', true, 'dns:///=0 dns:=0 ipv4:=0', 'Exception: invalid URI', function () {
    global $TARGET;
    [$host, $port] = explode(':', $TARGET);
    $ip = gethostbyname($host);
    $out = [];
    foreach (["dns:///{$TARGET}" => 'dns:///', "dns:{$TARGET}" => 'dns:', "ipv4:{$ip}:{$port}" => 'ipv4:'] as $target => $label) {
        $ch = new Grpc\Channel($target, ['credentials' => Grpc\ChannelCredentials::createInsecure()]);
        if ($ch->getTarget() !== $target) return "getTarget()={$ch->getTarget()}";
        $call = new Grpc\Call($ch, ECHO_M, dl3());
        $out[] = $label . '=' . $call->startBatch(fullBatch())->status->code;
    }
    return implode(' ', $out);
});

// After cancel() ext-grpc keeps accepting batches: sends are acknowledged,
// receives report CANCELLED. (Observed against ext-grpc 1.85.4.)
ledger('cancel-reports-cancelled-status', true,
    'unary=1:CANCELLED:NULL send=ok stream=1:NULL',
    'Exception: gRPC status 1: Call has been cancelled', function () {
    $call = new Grpc\Call(chan(), ECHO_M, dl3());
    $call->cancel();
    $r = $call->startBatch(fullBatch());
    $unary = "{$r->status->code}:{$r->status->details}:" . var_export($r->message, true);
    if ($r->send_message !== true || $r->metadata !== []) return 'unary result shape';

    $call = new Grpc\Call(chan(), ECHO_M, dl3());
    $call->cancel();
    $send = $call->startBatch([Grpc\OP_SEND_INITIAL_METADATA => []])->send_metadata === true ? 'ok' : 'no-ack';

    $call = new Grpc\Call(chan(), '/grpc.testing.TestService/StreamEcho', dl3());
    $call->startBatch([Grpc\OP_SEND_INITIAL_METADATA => [], Grpc\OP_SEND_MESSAGE => ['message' => ep('repeat:1000')],
        Grpc\OP_SEND_CLOSE_FROM_CLIENT => true, Grpc\OP_RECV_INITIAL_METADATA => true]);
    $call->startBatch([Grpc\OP_RECV_MESSAGE => true]);
    $call->cancel();
    $m = $call->startBatch([Grpc\OP_RECV_MESSAGE => true]);
    $st = $call->startBatch([Grpc\OP_RECV_STATUS_ON_CLIENT => true]);
    return "unary={$unary} send={$send} stream={$st->status->code}:" . var_export($m->message, true);
});

// C-core keeps deadlines in whole milliseconds and fires them a tick late, so
// a deadline of "now" still lets a loopback call through, while one clearly in
// the past fails without the call being made.
ledger('deadline-millisecond-resolution', true, 'now=0 span1us=0 past=4', 'now=4 span1us=4 past=4', function () {
    $code = fn(Grpc\Timeval $d) => (new Grpc\Call(chan(), ECHO_M, $d))->startBatch(fullBatch())->status->code;
    $ch = chan();
    (new Grpc\Call($ch, ECHO_M, dl3()))->startBatch(fullBatch()); // connect first
    return sprintf('now=%d span1us=%d past=%d', $code(Grpc\Timeval::now()), $code(new Grpc\Timeval(1)),
        $code(Grpc\Timeval::now()->subtract(new Grpc\Timeval(1_000_000))));
});

ledger('persistent-channel-ssl-shared', true, 'a=2 b=2', 'a=2 b=0', function () {
    global $TLS_TARGET, $CA_PEM;
    $nonce = uniqid('ssl-shared', true);
    $a = new Grpc\Channel($TLS_TARGET, [
        'credentials' => Grpc\ChannelCredentials::createSsl($CA_PEM),
        'grpc.probe_nonce' => $nonce,
    ]);
    $b = new Grpc\Channel($TLS_TARGET, [
        'credentials' => Grpc\ChannelCredentials::createSsl($CA_PEM),
        'grpc.probe_nonce' => $nonce,
    ]);
    if ($b->getConnectivityState() !== 0) return 'not-idle-at-start';
    $a->getConnectivityState(true);
    usleep(400_000);
    return sprintf('a=%d b=%d', $a->getConnectivityState(), $b->getConnectivityState());
});

ledger('persistent-channel-ssl-default-shared', true, 'a=2 b=2 c=2', 'a=2 b=0 c=0', function () {
    global $TLS_TARGET, $CA_PEM;
    $nonce = uniqid('ssl-default-shared', true);
    Grpc\ChannelCredentials::setDefaultRootsPem($CA_PEM);
    try {
        $a = new Grpc\Channel($TLS_TARGET, [
            'credentials' => Grpc\ChannelCredentials::createSsl(),
            'grpc.probe_nonce' => $nonce,
        ]);
        $b = new Grpc\Channel($TLS_TARGET, [
            'credentials' => Grpc\ChannelCredentials::createDefault(),
            'grpc.probe_nonce' => $nonce,
        ]);
        $c = new Grpc\Channel($TLS_TARGET, [
            'credentials' => Grpc\ChannelCredentials::createSsl($CA_PEM),
            'grpc.probe_nonce' => $nonce,
        ]);
    } finally {
        Grpc\ChannelCredentials::invalidateDefaultRootsPem();
    }
    if ($b->getConnectivityState() !== 0 || $c->getConnectivityState() !== 0) return 'not-idle-at-start';
    $a->getConnectivityState(true);
    usleep(400_000);
    return sprintf('a=%d b=%d c=%d', $a->getConnectivityState(), $b->getConnectivityState(), $c->getConnectivityState());
});

ledger('persistent-channel-ssl-isolated', true, 'a=2 b=0 c=0 d=0 e=0 f=0 g=0', 'a=2 b=0 c=0 d=0 e=0 f=0 g=0', function () {
    global $TLS_TARGET, $CA_PEM;
    $nonce = uniqid('ssl-isolated', true);
    $keyPem = (string)file_get_contents(__DIR__ . '/server/tls/server.key');
    $certPem = (string)file_get_contents(__DIR__ . '/server/tls/server.crt');
    Grpc\ChannelCredentials::invalidateDefaultRootsPem();
    $a = new Grpc\Channel($TLS_TARGET, [
        'credentials' => Grpc\ChannelCredentials::createSsl($CA_PEM),
        'grpc.probe_nonce' => $nonce,
    ]);
    $b = new Grpc\Channel($TLS_TARGET, [
        'credentials' => Grpc\ChannelCredentials::createSsl($CA_PEM . "\n"),
        'grpc.probe_nonce' => $nonce,
    ]);
    $c = new Grpc\Channel($TLS_TARGET, [
        'credentials' => Grpc\ChannelCredentials::createSsl(),
        'grpc.probe_nonce' => $nonce,
    ]);
    $d = new Grpc\Channel($TLS_TARGET, [
        'credentials' => Grpc\ChannelCredentials::createSsl($CA_PEM, $keyPem, $certPem),
        'grpc.probe_nonce' => $nonce,
    ]);
    $e = new Grpc\Channel($TLS_TARGET, [
        'credentials' => Grpc\ChannelCredentials::createInsecure(),
        'grpc.probe_nonce' => $nonce,
    ]);
    $f = new Grpc\Channel($TLS_TARGET, [
        'credentials' => Grpc\ChannelCredentials::createSsl($CA_PEM),
        'grpc.probe_nonce' => $nonce,
        'force_new' => true,
    ]);
    $cc = Grpc\CallCredentials::createFromPlugin(fn($u) => []);
    $g = new Grpc\Channel($TLS_TARGET, [
        'credentials' => Grpc\ChannelCredentials::createComposite(Grpc\ChannelCredentials::createSsl($CA_PEM), $cc),
        'grpc.probe_nonce' => $nonce,
    ]);
    $a->getConnectivityState(true);
    usleep(400_000);
    return sprintf(
        'a=%d b=%d c=%d d=%d e=%d f=%d g=%d',
        $a->getConnectivityState(),
        $b->getConnectivityState(),
        $c->getConnectivityState(),
        $d->getConnectivityState(),
        $e->getConnectivityState(),
        $f->getConnectivityState(),
        $g->getConnectivityState(),
    );
});

ledger('persistent-channel-default-roots-change-isolated', true, 'a=2 b=0', 'a=2 b=0', function () {
    global $TLS_TARGET, $CA_PEM;
    $nonce = uniqid('roots-change', true);
    Grpc\ChannelCredentials::setDefaultRootsPem($CA_PEM);
    $a = new Grpc\Channel($TLS_TARGET, [
        'credentials' => Grpc\ChannelCredentials::createSsl(),
        'grpc.probe_nonce' => $nonce,
    ]);
    Grpc\ChannelCredentials::invalidateDefaultRootsPem();
    $b = new Grpc\Channel($TLS_TARGET, [
        'credentials' => Grpc\ChannelCredentials::createSsl(),
        'grpc.probe_nonce' => $nonce,
    ]);
    $a->getConnectivityState(true);
    usleep(400_000);
    return sprintf('a=%d b=%d', $a->getConnectivityState(), $b->getConnectivityState());
});

ledger('persistent-channel-args-canonical-key', true, 'a=2 b=2 c=0 d=0', 'a=2 b=0 c=0 d=0', function () {
    global $TLS_TARGET, $CA_PEM;
    $nonce = uniqid('args-key', true);
    $a = new Grpc\Channel($TLS_TARGET, [
        'credentials' => Grpc\ChannelCredentials::createSsl($CA_PEM),
        'grpc.probe_nonce' => $nonce,
        'grpc.k1' => 1,
        'grpc.k2' => 'x',
    ]);
    $b = new Grpc\Channel($TLS_TARGET, [
        'credentials' => Grpc\ChannelCredentials::createSsl($CA_PEM),
        'grpc.k2' => 'x',
        'grpc.k1' => 1,
        'grpc.probe_nonce' => $nonce,
    ]);
    $c = new Grpc\Channel($TLS_TARGET, [
        'credentials' => Grpc\ChannelCredentials::createSsl($CA_PEM),
        'grpc.probe_nonce' => $nonce,
        'grpc.k1' => '1',
        'grpc.k2' => 'x',
    ]);
    $d = new Grpc\Channel($TLS_TARGET, [
        'credentials' => Grpc\ChannelCredentials::createSsl($CA_PEM),
        'grpc.probe_nonce' => $nonce,
        'grpc.k1' => '1,grpc.k2=x',
    ]);
    $a->getConnectivityState(true);
    usleep(400_000);
    return sprintf(
        'a=%d b=%d c=%d d=%d',
        $a->getConnectivityState(),
        $b->getConnectivityState(),
        $c->getConnectivityState(),
        $d->getConnectivityState(),
    );
});

ledger('persistent-channel-args-no-collision', true, 'a=2 c=0 d=0', 'a=2 c=2 d=2', function () {
    global $TARGET;
    $nonce = uniqid('args-nocollide', true);
    $a = new Grpc\Channel($TARGET, [
        'credentials' => Grpc\ChannelCredentials::createInsecure(),
        'grpc.probe_nonce' => $nonce,
        'grpc.k1' => 1,
        'grpc.k2' => 'x',
    ]);
    $c = new Grpc\Channel($TARGET, [
        'credentials' => Grpc\ChannelCredentials::createInsecure(),
        'grpc.probe_nonce' => $nonce,
        'grpc.k1' => '1',
        'grpc.k2' => 'x',
    ]);
    $d = new Grpc\Channel($TARGET, [
        'credentials' => Grpc\ChannelCredentials::createInsecure(),
        'grpc.probe_nonce' => $nonce,
        'grpc.k1' => '1,grpc.k2=x',
    ]);
    $a->getConnectivityState(true);
    usleep(400_000);
    return sprintf('a=%d c=%d d=%d', $a->getConnectivityState(), $c->getConnectivityState(), $d->getConnectivityState());
});

// ═══════════════════════════════ Runner ════════════════════════════════════

$pass = 0;
$fail = 0;
$open = 0;
foreach ($cases as $c) {
    try { $observed = ($c['fn'])(); }
    catch (Throwable $e) { $observed = 'HARNESS-ERROR: ' . get_class($e) . ': ' . $e->getMessage(); }

    if ($c['fixed']) {
        if ($observed === $c['expected']) { $pass++; echo "  ✓ {$c['id']} (parity)\n"; }
        else { $fail++; echo "  ✗ {$c['id']}: REGRESSED — expected \"{$c['expected']}\", got \"{$observed}\"\n"; }
    } else {
        if ($observed === $c['current']) { $pass++; $open++; echo "  ✓ {$c['id']} (documented divergence, ext-grpc: \"{$c['expected']}\")\n"; }
        elseif ($observed === $c['expected']) { $fail++; echo "  ✗ {$c['id']}: NOW MATCHES ext-grpc — flip fixed=true in this file\n"; }
        else { $fail++; echo "  ✗ {$c['id']}: drifted — documented \"{$c['current']}\", got \"{$observed}\"\n"; }
    }
}

printf("\n=== %d/%d passed (%d at parity, %d documented divergences open) ===\n",
    $pass, count($cases), $pass - $open, $open);
exit($fail === 0 ? 0 : 1);

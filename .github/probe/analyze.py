#!/usr/bin/env python3
"""Analyses the HTTP/2 frames dumped by the probe (frames/round-N.log.gz): who exceeds the concurrent streams limit
when a stream is refused (RST_STREAM code 7), and where bytes are lost when a response is shorter than expected."""
import gzip, re, sys, collections

LIMIT = 128
LINE = re.compile(r'^(\d+)\t([^\t]*)\t\[id: (0x[0-9a-f]+), L:(\S+) - R:(\S+)\] (INBOUND|OUTBOUND) ([A-Z_]+): ?(.*)$')


def kv(rest, key):
    m = re.search(r'\b' + key + r'=(\w+)', rest)
    return m.group(1) if m else None


def parse(path):
    meta = ''
    events = []
    with gzip.open(path, 'rt', errors='replace') as f:
        for line in f:
            if line.startswith('META\t'):
                meta = line[5:].strip()
                continue
            m = LINE.match(line)
            if not m:
                continue
            ts, thread, cid, l, r, direction, typ, rest = m.groups()
            events.append((int(ts), thread, cid, l, r, direction, typ, rest))
    return meta, events


def main(path):
    meta, events = parse(path)
    port = re.search(r'serverPort=(\d+)', meta).group(1)
    print('META', meta)
    print('events', len(events))
    t0 = events[0][0]
    open_srv = {}      # streamId -> ts of the inbound HEADERS (server view)
    closed_srv = collections.deque(maxlen=64)  # (ts, streamId) of the last END_STREAM sent by the server
    open_cli = {}
    srv_sum = collections.defaultdict(int)
    cli_sum = collections.defaultdict(int)
    srv_end = {}
    cli_end = {}
    refusals = []
    peak_srv = 0
    peak_cli = 0
    netty_at_refusal = []
    pending_headers = {}  # server: streamId -> (ts, open_before) for the last inbound HEADERS
    cli_hdr_before = {}
    stacks = []
    netty_open = {}   # streamId -> ts of STREAM_ACTIVE (Netty's own view of the server connection)
    netty_closed = {}
    for ts, thread, cid, l, r, direction, typ, rest in events:
        server = l.endswith(':' + port)
        sid = kv(rest, 'streamId')
        end = kv(rest, 'endStream') == 'true'
        if server and typ == 'STACK':
            stacks.append((kv(rest, 'streamId'), kv(rest, 'lagUs'), rest.split('stack=', 1)[1] if 'stack=' in rest else ''))
            continue
        if server and typ == 'STREAM_ACTIVE':
            netty_open[sid] = ts
            continue
        if server and typ == 'STREAM_CLOSED':
            netty_open.pop(sid, None)
            netty_closed[sid] = ts
            continue
        if server and typ == 'RST_STREAM' and direction == 'OUTBOUND' and kv(rest, 'errorCode') == '7':
            # what does Netty hold at this moment, and what do the frames say about each of those streams
            held = []
            for o_sid, o_ts in netty_open.items():
                ended = srv_end.get(o_sid)
                held.append((o_sid, 'final DATA logged %dus ago' % ((ts - ended) // 1000) if ended else 'final DATA not logged',
                             'client got END_STREAM' if o_sid in cli_end else 'client has not got END_STREAM'))
            netty_at_refusal.append((sid, len(netty_open), held))
        if server:
            if direction == 'INBOUND' and typ == 'HEADERS':
                pending_headers[sid] = (ts, len(open_srv))
                open_srv[sid] = ts
                peak_srv = max(peak_srv, len(open_srv))
            elif direction == 'OUTBOUND' and typ == 'RST_STREAM':
                code = kv(rest, 'errorCode')
                if code == '7' and sid in pending_headers:
                    ts_h, before = pending_headers[sid]
                    refusals.append(dict(sid=sid, ts=ts, ts_headers=ts_h, srv_open_before=before,
                                         cli_open_at_send=cli_hdr_before.get(sid), recent=list(closed_srv)[-8:]))
                open_srv.pop(sid, None)
            elif direction == 'OUTBOUND' and typ in ('DATA', 'HEADERS'):
                if typ == 'DATA':
                    srv_sum[sid] += int(kv(rest, 'length'))
                if end:
                    srv_end[sid] = ts
                    if open_srv.pop(sid, None) is not None:
                        closed_srv.append((ts, sid))
            elif typ == 'RST_STREAM':
                open_srv.pop(sid, None)
        else:
            if direction == 'OUTBOUND' and typ == 'HEADERS':
                cli_hdr_before[sid] = len(open_cli)
                open_cli[sid] = ts
                peak_cli = max(peak_cli, len(open_cli))
            elif direction == 'INBOUND' and typ in ('DATA', 'HEADERS'):
                if typ == 'DATA':
                    cli_sum[sid] += int(kv(rest, 'length'))
                if end:
                    cli_end[sid] = ts
                    open_cli.pop(sid, None)
            elif typ == 'RST_STREAM':
                open_cli.pop(sid, None)

    print('peak streams open by the frames: server=%d client=%d (limit %d)' % (peak_srv, peak_cli, LIMIT))
    print('refused streams (server sent RST_STREAM code 7): %d' % len(refusals))
    dist = collections.Counter(x['srv_open_before'] for x in refusals)
    print('streams open at the server (by its own frames) just before the refused HEADERS: %s' % sorted(dist.items()))
    dist = collections.Counter(x['cli_open_at_send'] for x in refusals)
    print('streams open at the client (by its own frames) when it sent the refused HEADERS: %s' % sorted(dist.items(), key=lambda kv: (kv[0] is None, kv[0])))
    for x in refusals[:6]:
        print('  stream %s: server open before=%s, client open when sent=%s; last closes before the refusal (us before HEADERS arrived):'
              % (x['sid'], x['srv_open_before'], x['cli_open_at_send']))
        print('    ', ['%s:%dus' % (s, (x['ts_headers'] - t) // 1000) for t, s in x['recent']])

    if netty_at_refusal:
        dist = collections.Counter(n for _, n, _ in netty_at_refusal)
        print("streams that Netty itself counts as active (STREAM_ACTIVE minus STREAM_CLOSED) when it refuses: %s"
              % sorted(dist.items()))
        # the streams Netty holds although the server has already written the last frame
        kinds = collections.Counter()
        for _, _, held in netty_at_refusal:
            for _, a, b in held:
                kinds[(a.split(' ago')[0].split(' ')[0] + ' ' + a.split(' ')[1] if a.startswith('final DATA logged') else a, b)] += 1
        print('what the streams held by Netty at the refusals are (frames: final DATA logged / client got END_STREAM):')
        for k, v in kinds.most_common():
            print('   %6d  %s' % (v, k))
        for sid, n, held in netty_at_refusal[:3]:
            late = [h for h in held if h[1].startswith('final DATA logged')]
            print('  refusal of stream %s: Netty active=%d; of those the server had already logged the final DATA of %d: %s'
                  % (sid, n, len(late), late[:6]))
    # delays between the last frame of a stream and the moment Netty frees its slot
    d1 = sorted((netty_closed[x] - srv_end[x]) // 1000 for x in netty_closed if x in srv_end)
    d2 = sorted((netty_closed[x] - cli_end[x]) // 1000 for x in netty_closed if x in cli_end)
    def pct(d, q):
        return d[min(len(d) - 1, int(len(d) * q))] if d else None
    if d1:
        print('server final DATA logged -> Netty STREAM_CLOSED (us): median=%s p99=%s max=%s negative=%d' % (pct(d1, .5), pct(d1, .99), d1[-1], sum(1 for x in d1 if x < 0)))
    if d2:
        print('client got END_STREAM -> Netty STREAM_CLOSED (us): median=%s p99=%s max=%s; closed AFTER the client got the end of the response: %d of %d'
              % (pct(d2, .5), pct(d2, .99), d2[-1], sum(1 for x in d2 if x > 0), len(d2)))

    if stacks:
        print('stack traces taken when Netty closed a stream more than 2ms after its final DATA frame (%d):' % len(stacks))
        noise = ('Promise', 'Notifier', 'Aggregator')
        sig = collections.Counter(';'.join([fr for fr in st.split(';') if fr and not any(n in fr for n in noise)][:22])
                                  for _, _, st in stacks)
        for k, v in sig.most_common(4):
            print('  %d x' % v)
            for fr in k.split(';'):
                if fr:
                    print('       ' + fr)

    short = [(sid, s) for sid, s in srv_sum.items() if sid in srv_end and s != 100000]
    cshort = [(sid, cli_sum.get(sid, 0), srv_sum.get(sid, 0)) for sid in cli_end if cli_sum.get(sid, 0) != srv_sum.get(sid, 0)]
    print('streams where the server sent a different total than 100000 bytes: %d' % len(short))
    print('streams where the client received a different total than the server sent: %d %s' % (len(cshort), cshort[:5]))


if __name__ == '__main__':
    main(sys.argv[1])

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
    pending_headers = {}  # server: streamId -> (ts, open_before) for the last inbound HEADERS
    cli_hdr_before = {}
    for ts, thread, cid, l, r, direction, typ, rest in events:
        server = l.endswith(':' + port)
        sid = kv(rest, 'streamId')
        end = kv(rest, 'endStream') == 'true'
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

    short = [(sid, s) for sid, s in srv_sum.items() if sid in srv_end and s != 100000]
    cshort = [(sid, cli_sum.get(sid, 0), srv_sum.get(sid, 0)) for sid in cli_end if cli_sum.get(sid, 0) != srv_sum.get(sid, 0)]
    print('streams where the server sent a different total than 100000 bytes: %d' % len(short))
    print('streams where the client received a different total than the server sent: %d %s' % (len(cshort), cshort[:5]))


if __name__ == '__main__':
    main(sys.argv[1])

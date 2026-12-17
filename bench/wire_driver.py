#!/usr/bin/env python3
"""Measure Cipple++ deliveries over TCP using the protocol in doc/behavior.md.

Measure before PUT and after parsing the state, before acknowledging it.
Report intermediate observations separately from final convergence.
"""

import argparse
import json
import os
import select
import socket
import struct
import threading
import time
import uuid

HEARTBEAT_INTERVAL = 5.0
T_HEARTBEAT_REQ, T_HEARTBEAT_RESP = 0, 1
T_PUT_REQ, T_PUT_RESP = 8, 9
T_SUB_REQ, T_SUB_RESP = 10, 11
T_DISPATCH_REQ, T_DISPATCH_RESP = 16, 17


def write_id() -> bytes:
    raw = bytearray(uuid.uuid4().bytes)
    raw[:6] = (time.time_ns() // 1_000_000).to_bytes(6, "big")
    raw[6] = 0x70 | (raw[6] & 0x0F)
    return bytes(raw)


def enc_str(b: bytearray, s: str):
    d = s.encode()
    b += struct.pack(">Q", len(d)) + d


def dec_bytes(buf: bytes, pos: int):
    (n,) = struct.unpack_from(">Q", buf, pos)
    pos += 8
    if n > len(buf) - pos:
        raise ValueError("truncated state field")
    return buf[pos: pos + n], pos + n


def send_frame(sock: socket.socket, body: bytes):
    sock.sendall(struct.pack(">i", len(body)) + body)


def heartbeat_if_idle(sock: socket.socket, last_sent: float) -> float:
    if time.monotonic() - last_sent >= HEARTBEAT_INTERVAL:
        send_frame(sock, bytes([T_HEARTBEAT_REQ]) + uuid.uuid4().bytes)
        return time.monotonic()
    return last_sent


def recv_exact(sock: socket.socket, n: int):
    out = bytearray()
    while len(out) < n:
        ch = sock.recv(n - len(out))
        if not ch:
            raise ConnectionError("eof")
        out += ch
    return bytes(out)


def recv_frame(sock: socket.socket):
    (ln,) = struct.unpack(">i", recv_exact(sock, 4))
    if not 0 < ln <= 16 * 1024 * 1024:
        raise ValueError("bad frame len")
    return recv_exact(sock, ln)


def parse_dispatch(body: bytes):
    if body[0] != T_DISPATCH_REQ:
        raise ValueError("expected a state dispatch")
    app, pos = dec_bytes(body, 17)
    key, pos = dec_bytes(body, pos)
    observed, modified = struct.unpack_from(">qq", body, pos)
    pos += 16
    value = None
    if modified:
        value, pos = dec_bytes(body, pos)
    if not 0 <= modified <= observed or pos != len(body):
        raise ValueError("invalid state revision or trailing bytes")
    return body[1:17], {"app": app, "key": key, "value": value}, modified


def put_encode(rid: bytes, app: str, key: str, value: bytes) -> bytes:
    b = bytearray()
    b.append(T_PUT_REQ)
    b += rid
    enc_str(b, app)
    enc_str(b, key)
    b += struct.pack(">Q", len(value)) + value
    b += struct.pack(">q", -1)
    return bytes(b)


def sub_encode(rid: bytes, app: str, key: str) -> bytes:
    b = bytearray()
    b.append(T_SUB_REQ)
    b += rid
    enc_str(b, app)
    enc_str(b, key)
    b += struct.pack(">qq", -1, 0)
    return bytes(b)


def dispatch_resp_encode(reply_uuid: bytes) -> bytes:
    b = bytearray()
    b.append(T_DISPATCH_RESP)
    b += reply_uuid
    b.append(1)
    return bytes(b)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--servers", required=True, help="host:port,host:port...")
    ap.add_argument("--app", required=True)
    ap.add_argument("--key", required=True)
    ap.add_argument("--subs", type=int, default=1)
    ap.add_argument("--warmup", type=int, default=5)
    ap.add_argument("--ops", type=int, default=20)
    ap.add_argument("--gap-ms", type=int, default=50)
    ap.add_argument("--deadline-ms", type=int, default=15000)
    ap.add_argument("--value-bytes", type=int, default=256)
    ap.add_argument("--t0", type=int, default=None)
    ap.add_argument(
        "--out", required=True, help="summary json path (raw .jsonl sibling)"
    )
    ap.add_argument("--timeout", type=int, default=30)
    a = ap.parse_args()
    if a.subs < 1 or a.ops < 1 or a.warmup < 0 or a.gap_ms < 0:
        ap.error("need positive subs/ops and nonnegative warmup/gap")
    if a.value_bytes < 16 or a.timeout <= 0 or a.deadline_ms <= 0:
        ap.error("need at least 16 payload bytes and positive timeouts")
    servers = []
    for s in a.servers.split(","):
        h, p = s.rsplit(":", 1)
        servers.append((h, int(p)))
    t0 = a.t0 if a.t0 is not None else int(time.time() * 1000)
    # Deterministic placement by node index.
    # sub i -> servers[i % N], pub -> servers[0] (node 1).
    sub_homes = [servers[i % len(servers)] for i in range(a.subs)]
    pub_home = servers[0]
    placement = "index-mod: sub i -> servers[i % N], pub -> servers[0] (node 1)"
    lock = threading.Lock()
    recv = {}  # (seq, sub) -> dict
    errors = []
    stop = threading.Event()
    ready = set()
    put_replies = {}  # request UUID -> committed modification revision (0 on failure)
    publications = {}  # payload UUID -> sequence in this run

    def subscriber_loop(idx, host, port):
        sk = None
        try:
            sk = socket.create_connection((host, port), timeout=a.timeout)
            sk.settimeout(a.timeout)
            rid = uuid.uuid4().bytes
            send_frame(sk, sub_encode(rid, a.app, a.key))
            last_sent = time.monotonic()
            body = recv_frame(sk)
            if not (body[0] == T_SUB_RESP and body[1:17] == rid and body[17] == 1):
                with lock:
                    errors.append(f"sub{idx}: subscribe rejected")
                return
            while not stop.is_set():
                # Only poll between frames. A timeout partway through a state would
                # otherwise discard a partial prefix or value and desynchronize TCP.
                if not select.select([sk], [], [], 0.2)[0]:
                    last_sent = heartbeat_if_idle(sk, last_sent)
                    continue
                body = recv_frame(sk)
                if body[0] == T_HEARTBEAT_RESP:
                    continue
                reply_uuid, ent, modified = parse_dispatch(body)
                t_recv = int(time.time() * 1000)
                t_recv_ns = time.perf_counter_ns()
                if ent["app"] != a.app.encode() or ent["key"] != a.key.encode():
                    raise ValueError("unexpected topic")
                send_frame(sk, dispatch_resp_encode(reply_uuid))
                last_sent = time.monotonic()
                with lock:
                    if idx not in ready:
                        # A new subscription always sends its current state, including absence.
                        ready.add(idx)
                        continue
                    sequence = publications.get((ent["value"] or b"")[:16])
                    if sequence is not None and (sequence, idx) not in recv:
                        recv[(sequence, idx)] = {
                            "attempt": reply_uuid.hex(),
                            "t_recv": t_recv,
                            "t_recv_ns": t_recv_ns,
                            "modified": modified,
                        }
        except Exception as e:
            with lock:
                errors.append(f"sub{idx}: {e}")
        finally:
            if sk is not None:
                sk.close()

    threads = [
        threading.Thread(target=subscriber_loop, args=(i, h, p), daemon=True)
        for i, (h, p) in enumerate(sub_homes)
    ]
    for t in threads:
        t.start()
    ready_until = time.monotonic() + a.timeout
    while time.monotonic() < ready_until:
        with lock:
            if len(ready) == a.subs or errors:
                break
        time.sleep(0.01)
    if len(ready) != a.subs:
        errors.append(f"subscribe barrier: {len(ready)}/{a.subs} ready")
    t_pub = {}
    t_pub_ns = {}
    warmup_ids = []
    request_ids = []
    publisher = socket.create_connection(pub_home, timeout=a.timeout)
    publisher.settimeout(None)
    publisher_sent = time.monotonic()

    def wait_until(due: float):
        nonlocal publisher_sent
        while (remaining := due - time.monotonic()) > 0:
            time.sleep(min(HEARTBEAT_INTERVAL, remaining))
            if time.monotonic() < due:
                publisher_sent = heartbeat_if_idle(publisher, publisher_sent)

    def read_put_replies():
        try:
            while not stop.is_set():
                response = recv_frame(publisher)
                if response[0] == T_HEARTBEAT_RESP:
                    continue
                with lock:
                    if len(response) != 26 or response[0] != T_PUT_RESP:
                        errors.append("invalid PUT response")
                    else:
                        rid = response[1:17]
                        if rid not in publications or rid in put_replies:
                            errors.append("unknown or duplicate PUT reply")
                        revision = struct.unpack_from(">q", response, 18)[0]
                        put_replies[rid] = revision if response[17] == 1 and revision > 0 else 0
        except Exception as error:
            if not stop.is_set():
                with lock:
                    errors.append(f"publisher: {error}")

    def publish(sequence, request_id, measured=False):
        nonlocal publisher_sent
        # Use the same binary request tag and exact payload length as the C++ driver.
        value = request_id + b"x" * (a.value_bytes - len(request_id))
        frame = put_encode(request_id, a.app, a.key, value)
        with lock:
            publications[request_id] = sequence
        if measured:
            t_pub[sequence] = int(time.time() * 1000)
            t_pub_ns[sequence] = time.perf_counter_ns()
        send_frame(publisher, frame)
        publisher_sent = time.monotonic()

    reply_reader = threading.Thread(target=read_put_replies, daemon=True)
    reply_reader.start()
    try:
        # warmup
        for w in range(a.warmup):
            seq = -1 - w
            rid = write_id()
            warmup_ids.append(rid)
            publish(seq, rid)
            if a.gap_ms > 0:
                wait_until(time.monotonic() + a.gap_ms / 1000.0)
            # best-effort drain for warmup
            end = time.monotonic() + min(a.deadline_ms / 1000, 5.0)
            while time.monotonic() < end:
                with lock:
                    ok = all((seq, i) in recv for i in range(a.subs))
                if ok:
                    break
                time.sleep(0.01)
        # measurement
        wall_start = int(time.time() * 1000)
        schedule = time.monotonic()
        for seq in range(a.ops):
            wait_until(schedule + seq * a.gap_ms / 1000)
            rid = write_id()
            request_ids.append(rid)
            publish(seq, rid, measured=True)
        last_pub = t_pub.get(a.ops - 1, 0)
        # drain
        deadline = time.monotonic() + a.deadline_ms / 1000.0
        drained = False
        while time.monotonic() < deadline:
            with lock:
                ok = all((a.ops - 1, i) in recv for i in range(a.subs))
                ok = ok and len(put_replies) == len(request_ids) + len(warmup_ids)
            if ok:
                drained = True
                break
            publisher_sent = heartbeat_if_idle(publisher, publisher_sent)
            time.sleep(0.01)
        wall_end = int(time.time() * 1000)
        if not drained:
            with lock:
                errors.append(f"drain_timeout within {a.deadline_ms}ms")
        with lock:
            accepted = sum(bool(put_replies.get(rid)) for rid in request_ids)
            if accepted != a.ops:
                errors.append(f"publisher accepted {accepted}/{a.ops}")
            warmup_accepted = sum(bool(put_replies.get(rid)) for rid in warmup_ids)
            if warmup_accepted != a.warmup:
                errors.append(f"warm-up accepted {warmup_accepted}/{a.warmup}")
    finally:
        stop.set()
        try:
            publisher.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        publisher.close()
        reply_reader.join(timeout=5)
    for t in threads:
        t.join(timeout=5)
    raw_path = a.out[:-5] + ".jsonl" if a.out.endswith(".json") else a.out + ".jsonl"
    os.makedirs(os.path.dirname(os.path.abspath(raw_path)), exist_ok=True)
    lats = []
    per = [[] for _ in range(a.subs)]
    received = 0
    with open(raw_path, "w", encoding="utf-8") as f:
        for seq in range(a.ops):
            tp = t_pub.get(seq, -1)
            for i in range(a.subs):
                r = recv.get((seq, i))
                if r and tp != -1:
                    if r["modified"] != put_replies.get(request_ids[seq]):
                        errors.append(f"sub{i}: revision mismatch for write {seq}")
                    lat = round((r["t_recv_ns"] - t_pub_ns[seq]) / 1_000_000, 3)
                    lats.append(lat)
                    per[i].append(lat)
                    received += 1
                    f.write(
                        json.dumps(
                            {
                                "seq": seq,
                                "subscriber": i,
                                "delivery_id": r["attempt"],
                                "modified": r["modified"],
                                "req_uuid": request_ids[seq].hex(),
                                "t_publish_ms": tp,
                                "t_recv_ms": r["t_recv"],
                                "latency_ms": lat,
                                "result": "ok",
                                "error": "",
                            }
                        )
                        + "\n"
                    )
                else:
                    f.write(
                        json.dumps(
                            {
                                "seq": seq,
                                "subscriber": i,
                                "delivery_id": "",
                                "req_uuid": request_ids[seq].hex(),
                                "t_publish_ms": tp,
                                "t_recv_ms": -1,
                                "latency_ms": -1,
                                "result": "unobserved",
                                "error": "" if drained else "not_received_within_deadline",
                            }
                        )
                        + "\n"
                    )

    def pct(v, q):
        if not v:
            return -1
        v = sorted(v)
        import math

        idx = max(0, min(len(v) - 1, math.ceil(q * len(v)) - 1))
        return v[idx]

    total = a.ops * a.subs
    comp = sum(1 for s in range(a.ops) if all((s, i) in recv for i in range(a.subs)))
    wall_s = max(1, wall_end - wall_start) / 1000.0
    last_recv = 0
    with lock:
        for (k, _), r in recv.items():
            if 0 <= k < a.ops and r["t_recv"] > last_recv:
                last_recv = r["t_recv"]
    converged = sum((a.ops - 1, i) in recv for i in range(a.subs))
    summary = {
        "engine": "cpp-wire-python",
        "observation": "before PUT send to DISPATCH parse, before ACK",
        "placement": placement,
        "converged_subscribers": converged,
        "servers": a.servers,
        "sub_homes": [f"{h}:{p}" for h, p in sub_homes],
        "pub_home": f"{pub_home[0]}:{pub_home[1]}",
        "app": a.app,
        "key": a.key,
        "num_subscribers": a.subs,
        "warmup_ops": a.warmup,
        "meas_ops": a.ops,
        "gap_ms": a.gap_ms,
        "deadline_ms": a.deadline_ms,
        "value_bytes": a.value_bytes,
        "t0_ms": t0,
        "subscribe_barrier": "initial state received and ACK sent",
        "subscribed": len(ready),
        "measurement_start_ms": wall_start,
        "measurement_end_ms": wall_end,
        "send_span_ms": (max(t_pub_ns.values()) - min(t_pub_ns.values())) / 1_000_000 if t_pub_ns else 0,
        "wall_ms": wall_end - wall_start,
        "completed_ops": comp,
        "goodput_ops": round(comp / wall_s, 3),
        "coverage_pct": round(received * 100.0 / total if total else 0, 3),
        "received_pairs": received,
        "total_pairs": total,
        "drain_ms": (last_recv - last_pub) if last_recv and last_pub else -1,
        "p50_ms": pct(lats, 0.5),
        "p95_ms": pct(lats, 0.95),
        "p99_ms": pct(lats, 0.99),
        "per_subscriber": [
            {
                "subscriber": i,
                "n": len(per[i]),
                "p50_ms": pct(per[i], 0.5),
                "p95_ms": pct(per[i], 0.95),
                "p99_ms": pct(per[i], 0.99),
            }
            for i in range(a.subs)
        ],
        "errors": errors,
        "raw_jsonl": raw_path,
    }
    os.makedirs(os.path.dirname(os.path.abspath(a.out)), exist_ok=True)
    with open(a.out, "w", encoding="utf-8") as f:
        json.dump(summary, f, indent=2)
    print(json.dumps(summary, indent=2))
    return 0 if converged == a.subs and not errors else 1


if __name__ == "__main__":
    raise SystemExit(main())

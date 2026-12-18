"""Exercise quorum, failover and snapshot catch-up using separate Windows processes."""

from __future__ import annotations

import socket
import sqlite3
import time
import traceback
import uuid
from contextlib import ExitStack, closing
from pathlib import Path

from cipple_acceptance.protocol import (
    DELETE_RESPONSE,
    GET_RESPONSE,
    HEARTBEAT_REQUEST,
    HEARTBEAT_RESPONSE,
    PUT_REQUEST,
    PUT_RESPONSE,
    SUBSCRIBED,
    Conn,
    ProtocolError,
    decode_body,
    decode_bool_response,
    decode_subscribe,
    decode_dispatch,
    decode_get,
    decode_retry,
    decode_write,
    delete_request,
    dispatch_response,
    frame,
    get_request,
    put_request,
    subscribe_request,
    write_id,
)
from cipple_acceptance.runtime import Child, cmdline, reserve_ports

APP = b"raft"


def eventually(probe, detail: str, timeout: float = 15):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = probe()
        if result is not None and result is not False:
            return result
        time.sleep(0.05)
    raise AssertionError(detail)


def rows(path: Path, sql: str, parameters=()):
    with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=5)) as db:
        return db.execute(sql, parameters).fetchall()


class Cluster:
    def __init__(self, server: Path, client: Path, directory: Path, env: dict[str, str], members: int = 3):
        directory.mkdir(parents=True)
        self.server, self.client, self.directory, self.env = server, client, directory, env
        ports = reserve_ports(2 * members)
        self.app_ports, self.raft_ports = ports[:members], ports[members:]
        self.nodes: dict[int, Child] = {}
        self.commands: list[str] = []
        self.observations: list[str] = []

    def db(self, node: int) -> Path:
        return self.directory / f"node-{node}.db"

    def command(self, args: list[str]) -> Child:
        self.commands.append(cmdline(args))
        return Child(args, self.directory, self.env)

    def start(self, node: int, *options: str) -> None:
        peers = ",".join(f"{peer + 1}@127.0.0.1:{port}"
                         for peer, port in enumerate(self.raft_ports) if peer != node)
        child = self.command([
            str(self.server), str(self.app_ports[node]), str(self.db(node)), "--id", str(node + 1),
            "--raft-port", str(self.raft_ports[node]), "--peers", peers, "--snapshot-distance", "16", *options,
        ])
        self.nodes[node] = child
        assert child.wait_for("Listening on", 10), child.text()

    def stop(self, node: int) -> None:
        child = self.nodes.pop(node)
        child.kill()
        if child.text("stderr"):
            self.observations.append(f"node {node + 1} stderr\n{child.text('stderr')}")

    def close(self) -> None:
        for node in list(self.nodes):
            self.stop(node)

    def connect(self, node: int, timeout: float = 5) -> Conn:
        return Conn("127.0.0.1", self.app_ports[node], timeout)

    def request(self, node: int, message: bytes) -> bytes:
        conn = self.connect(node)
        try:
            return conn.request(message)
        finally:
            conn.close()

    def leader(self) -> int:
        def find():
            for node, child in self.nodes.items():
                assert child.proc.poll() is None, child.text()
                try:
                    reply = self.request(node, get_request(uuid.uuid4(), APP, b"probe"))
                except (OSError, EOFError):
                    continue
                if reply[0] == GET_RESPONSE:
                    return node
            return None

        return eventually(find, "no node could serve a linearizable read")

    def start_all(self) -> None:
        for node in range(len(self.app_ports)):
            self.start(node)

    def endpoints(self, first: int) -> str:
        nodes = [first] + [node for node in range(len(self.app_ports)) if node != first]
        return ",".join(f"127.0.0.1:{self.app_ports[node]}" for node in nodes)

    def cli(self, first: int, command: str, *fields: str, request_id: uuid.UUID | None = None):
        args = [str(self.client), "--timeout-ms", "7000"]
        if request_id is not None:
            args += ["--request-id", str(request_id)]
        child = self.command([*args, self.endpoints(first), command, "raft", "switch", *fields])
        code = child.finish(10)
        self.observations.append(f"{command} exit={code}\n{child.text()}")
        return code, child.text("stdout"), child.text("stderr")

    def committed_index(self, node: int, request_id: uuid.UUID) -> int | None:
        result = rows(self.db(node), "SELECT log_index FROM request_result WHERE uuid=? AND status=1",
                      (request_id.bytes,))
        return result[0][0] if result else None


def rpc_limits(cluster: Cluster) -> None:
    def expect_closed(conn: socket.socket, timeout: float) -> None:
        conn.settimeout(timeout)
        try:
            assert conn.recv(1) == b"", "unexpected Raft reply"
        except ConnectionError:
            pass

    def expect_open(conn: socket.socket) -> None:
        conn.settimeout(0.1)
        try:
            conn.recv(1)
        except TimeoutError:
            return
        raise AssertionError("Raft session was not admitted")

    cluster.start(0, "--max-raft-connections", "2", "--raft-rpc-timeout-ms", "1200")
    endpoint = ("127.0.0.1", cluster.raft_ports[0])
    # No other members are running yet. Both slots belong to the probes.
    with socket.create_connection(endpoint) as idle, socket.create_connection(endpoint) as partial:
        partial.sendall(b"\x00")
        expect_open(idle)
        expect_open(partial)
        with socket.create_connection(endpoint) as extra:
            expect_closed(extra, 0.6)
        reply = cluster.request(0, frame(HEARTBEAT_REQUEST, uuid.uuid4()))
        assert decode_bool_response(reply, HEARTBEAT_RESPONSE)
        expect_closed(idle, 2.5)
        expect_closed(partial, 1)
    with socket.create_connection(endpoint) as replacement:
        expect_open(replacement)

    cluster.start(1)
    cluster.start(2)
    mutation = write_id()
    reply = cluster.request(cluster.leader(), put_request(mutation, APP, b"rpc", b"ok"))
    revision = decode_write(reply, PUT_RESPONSE).revision
    assert revision
    eventually(lambda: all(cluster.committed_index(i, mutation) == revision for i in range(3)),
               "replication did not resume after RPC slots were released")


def follower_pressure(cluster: Cluster) -> None:
    cluster.start_all()
    leader = cluster.leader()
    follower = (leader + 1) % 3
    db = cluster.db(follower)
    wal = Path(str(db) + "-wal")
    with closing(cluster.connect(leader, timeout=10)) as conn:
        seed = write_id()
        assert decode_write(conn.request(put_request(seed, APP, b"large", b"start")), PUT_RESPONSE).status == 1
        eventually(lambda: cluster.committed_index(follower, seed), "missing seed on follower")
        with closing(sqlite3.connect(db.resolve().as_uri() + "?mode=ro", uri=True)) as reader:
            reader.execute("BEGIN")
            reader.execute("SELECT count(*) FROM configuration").fetchone()
            for i in range(15):
                last = write_id()
                request = put_request(last, APP, b"large", bytes([i]) * (6 << 20))
                result = decode_write(conn.request(request), PUT_RESPONSE)
                assert result.status == 1, result
                if i < 10:
                    eventually(lambda: cluster.committed_index(follower, last), "follower fell behind before pressure")
            eventually(lambda: "Pausing new Raft entries" in cluster.nodes[follower].text("stderr"),
                       "follower did not pause replication")
            assert not cluster.committed_index(follower, last)
            assert wal.stat().st_size < 85 << 20
            assert cluster.leader() == leader, "large writes caused an unnecessary election"
            for node in (n for n in cluster.nodes if n != follower):
                log = Path(str(cluster.db(node)) + ".raft")
                retained = rows(log, "SELECT COALESCE(sum(length(payload)),0) FROM raft_log")[0][0]
                assert retained < 48 << 20, f"uncompacted log on node {node + 1}: {retained}"
        eventually(lambda: cluster.committed_index(follower, last) == result.revision,
                   "follower did not catch up after the reader closed", timeout=25)
        assert rows(db, "SELECT length(value), hex(substr(value, -1)) FROM configuration") == [(6 << 20, "0E")]
        cluster.observations.append(f"leader {leader + 1} stayed available, follower {follower + 1} caught up")


def quorum_pressure(cluster: Cluster) -> None:
    cluster.start_all()
    leader = cluster.leader()
    followers = [node for node in cluster.nodes if node != leader]
    with closing(cluster.connect(leader, timeout=12)) as conn, ExitStack() as pins:
        seed = write_id()
        assert decode_write(conn.request(put_request(seed, APP, b"hot", b"seed")), PUT_RESPONSE).status == 1
        for follower in followers:
            eventually(lambda: cluster.committed_index(follower, seed), "missing seed on follower")
            uri = cluster.db(follower).resolve().as_uri() + "?mode=ro"
            reader = pins.enter_context(closing(sqlite3.connect(uri, uri=True)))
            reader.execute("BEGIN")
            reader.execute("SELECT count(*) FROM configuration").fetchone()

        for i in range(16):
            mutation = write_id()
            request = put_request(mutation, APP, b"hot", bytes([i]) * (6 << 20))
            reply = conn.request(request)
            if reply[0] != PUT_RESPONSE:
                decode_retry(reply, mutation)
                break
            assert decode_write(reply, PUT_RESPONSE).status == 1
            if i < 10:
                for follower in followers:
                    eventually(lambda: cluster.committed_index(follower, mutation), "follower fell behind")
        else:
            raise AssertionError("both blocked followers continued taking new mutations")
        for follower in followers:
            eventually(lambda: "Pausing new Raft entries" in cluster.nodes[follower].text("stderr"),
                       "expected backpressure on both followers")
        # The old leader may have persisted the first attempt. Further retries must
        # not accumulate copies while the followers cannot replicate the command.
        for _ in range(4):
            decode_retry(conn.request(request), mutation)
        log = Path(str(cluster.db(leader)) + ".raft")
        copies = rows(log, "SELECT count(*) FROM raft_log WHERE instr(payload, ?) > 0", (mutation.bytes,))[0][0]
        assert copies <= 1, f"old leader retained {copies} copies of one blocked request"

    active = cluster.leader()
    with closing(cluster.connect(active, timeout=12)) as conn:
        result = decode_write(conn.request(request), PUT_RESPONSE)
        assert result.status == 1 and decode_write(conn.request(request), PUT_RESPONSE) == result
    eventually(lambda: all(cluster.committed_index(n, mutation) == result.revision for n in cluster.nodes),
               "the retried request did not converge after both readers closed", timeout=25)


def read_index(cluster: Cluster) -> None:
    cluster.start_all()
    leader = cluster.leader()
    key = b"read-index"
    with closing(cluster.connect(leader, timeout=10)) as conn:
        seed = put_request(write_id(), APP, key, b"first")
        first = decode_write(conn.request(seed), PUT_RESPONSE).revision
        assert first

        def progress():
            return [(log_range(Path(str(cluster.db(i)) + ".raft")),
                     rows(cluster.db(i), "SELECT applied_index, applied_time_ms FROM raft_state")[0])
                    for i in cluster.nodes]

        eventually(lambda: all(applied == first for _, (applied, _) in progress()), "seed was not applied")
        baseline = progress()
        requests = [uuid.uuid4() for _ in range(64)]
        conn.send(b"".join(get_request(token, APP, key) for token in requests))
        for token in requests:
            reply = conn.read_frame()
            assert decode_body(reply)[1] == token
            state = decode_get(reply)
            assert state.value == b"first" and state.observed == first, state
        assert progress() == baseline, (baseline, progress())

        # One TCP burst containing reads on both sides of a write.
        conn.send(get_request(uuid.uuid4(), APP, key) +
                  put_request(write_id(), APP, key, b"second") +
                  get_request(uuid.uuid4(), APP, key))
        assert decode_get(conn.read_frame()).value == b"first"
        second = decode_write(conn.read_frame(), PUT_RESPONSE).revision
        assert second == first + 1, (first, second)
        latest = decode_get(conn.read_frame())
        assert latest.value == b"second" and latest.observed == latest.modified == second, latest
        assert log_range(Path(str(cluster.db(leader)) + ".raft"))[1] == second
        cluster.observations.append(f"64 reads left all replicas unchanged at {first}; GET/PUT/GET ended at {second}")


def two_node_partition(cluster: Cluster) -> None:
    # A two-member leader can retain its role indefinitely without the other vote.
    cluster.start_all()
    leader = cluster.leader()
    follower = 1 - leader
    log = Path(str(cluster.db(leader)) + ".raft")
    seed = put_request(write_id(), APP, b"seed", b"visible")
    before = decode_write(cluster.request(leader, seed), PUT_RESPONSE).revision
    assert before and log_range(log)[1] == before
    with closing(cluster.connect(leader, timeout=10)) as reader:
        for _ in range(10):
            state = decode_get(reader.request(get_request(uuid.uuid4(), APP, b"seed")))
            assert state.value == b"visible" and state.observed == before, state
        assert log_range(log)[1] == before
        cluster.stop(follower)
        # No pending writes and no newer term: neither a cached quorum nor a
        # fully applied log is sufficient to read after losing the second vote.
        token = uuid.uuid4()
        decode_retry(reader.request(get_request(token, APP, b"seed")), token)
        assert log_range(log)[1] == before
    cluster.observations.append(f"GET kept log at {before}, then lost quorum and retried without appending")
    mutation = write_id()
    request = put_request(mutation, APP, b"pending", b"x" * (2 << 20))
    other = write_id()
    probe = uuid.uuid4()
    with closing(cluster.connect(leader, timeout=10)) as conn:
        decode_retry(conn.request(request), mutation)
        assert cluster.committed_index(leader, mutation) is None
        for token, message in ((mutation, request), (other, delete_request(other, APP, b"pending")),
                               (probe, get_request(probe, APP, b"pending"))):
            decode_retry(conn.request(message), token)
            tail = log_range(log)[1]
            assert tail <= before + 1, f"uncommitted log grew from {before} to {tail}"
    cluster.start(follower)
    active = cluster.leader()
    result = decode_write(cluster.request(active, request), PUT_RESPONSE)
    assert result.status == 1
    eventually(lambda: all(cluster.committed_index(n, mutation) == result.revision for n in cluster.nodes),
               "the pending write did not converge after restoring the second vote")
    assert all(cluster.committed_index(n, other) is None for n in cluster.nodes)
    cluster.observations.append(f"log tail {before} -> {tail} without quorum, write committed at {result.revision}")


def configuration_capacity(cluster: Cluster) -> None:
    limits = ("--max-configurations", "1", "--max-configuration-bytes", "12")
    cluster.start(0, *limits)
    cluster.start(2, *limits[:-1], "13")
    eventually(lambda: any("Rejected Raft peer" in child.text("stderr") for child in cluster.nodes.values()),
               "incompatible state-machine limits did not reject peer traffic")
    for node in cluster.nodes:
        probe = uuid.uuid4()
        decode_retry(cluster.request(node, get_request(probe, APP, b"switch")), probe)

    cluster.start(1, *limits)
    leader = cluster.leader()
    assert leader != 2
    assert cluster.cli(leader, "put", "ok")[:2] == (0, "OK\n")  # 4 + 6 + 2 bytes
    # Check the condition first even when the intended replacement is too large.
    conflict = put_request(write_id(), APP, b"switch", b"big", expected=0)
    assert decode_write(cluster.request(leader, conflict), PUT_RESPONSE).status == 2
    assert cluster.cli(leader, "put", "no")[:2] == (0, "OK\n")
    assert cluster.cli(leader, "put", "ok")[:2] == (0, "OK\n")
    code, _, error = cluster.cli(leader, "put", "big")
    assert code != 0 and "capacity exceeded" in error, (code, error)
    denied = put_request(write_id(), APP, b"k", b"x")
    assert decode_write(cluster.request(leader, denied), PUT_RESPONSE).status == 6
    assert cluster.cli(leader, "get")[:2] == (0, "ok\n")

    def usage(node):
        return rows(cluster.db(node), "SELECT configuration_count,configuration_bytes FROM raft_state")[0]

    eventually(lambda: usage(0) == usage(1) == (1, 12), "replicas disagree on live configuration usage")
    assert usage(2) == (0, 0)
    assert decode_write(cluster.request(leader, delete_request(write_id(), APP, b"switch")), DELETE_RESPONSE).status == 1
    eventually(lambda: usage(0) == usage(1) == (0, 0), "delete failed to refund capacity")
    cluster.close()

    for node in (0, 1):
        cluster.start(node, *limits)
    leader = cluster.leader()
    assert decode_write(cluster.request(leader, denied), PUT_RESPONSE).status == 6
    fresh = put_request(write_id(), APP, b"k", b"x")
    assert decode_write(cluster.request(leader, fresh), PUT_RESPONSE).status == 1
    eventually(lambda: usage(0) == usage(1) == (1, 6), "reopened group did not reuse freed capacity")


def replica_routing(cluster: Cluster) -> None:
    cluster.start(0, "--max-connections", "10")
    cluster.start(1)
    cluster.start(2)
    first = cluster.leader()
    assert cluster.cli(first, "put", "hot-key")[:2] == (0, "OK\n")

    # Every subscription has the same key and the same list of replicas.
    counts = [0, 0, 0]
    for _ in range(36):
        child = cluster.command([str(cluster.client), "--unsubscribe-after", "1",
                                 cluster.endpoints(0), "subscribe", "raft", "switch"])
        assert child.finish(8) == 0 and "hot-key" in child.text("stdout"), child.text()
        source = next((i for i, port in enumerate(cluster.app_ports)
                       if f"Connected to 127.0.0.1:{port}\n" in child.text("stderr")), None)
        assert source is not None, child.text()
        counts[source] += 1
    cluster.observations.append(f"36 independent subscriptions by replica: {counts}")
    assert all(counts), counts

    with ExitStack() as stack:
        sockets = [stack.enter_context(closing(cluster.connect(0))) for _ in range(9)]
        for conn in sockets:
            assert decode_bool_response(conn.request(frame(HEARTBEAT_REQUEST, uuid.uuid4())), HEARTBEAT_RESPONSE)
        probe = uuid.uuid4()
        kind, request, role = decode_body(cluster.request(0, frame(26, probe, bytes(9))))
        assert kind == 27 and request == probe and role.u8() == 3
        listener = reserve_ports(1)[0]

        def watch(start, *flags):
            watcher = cluster.command([str(cluster.client), "--selector", "ordered", *flags,
                                       cluster.endpoints(start), "subscribe", "raft", "switch"])
            stack.callback(watcher.kill)
            assert watcher.wait_for("hot-key", 8, "stdout"), watcher.text()
            assert f"Connected to 127.0.0.1:{listener}" in watcher.text("stderr"), watcher.text()
            return watcher

        captain = watch(0, "--relay-port", str(listener))
        # The first server has no captain, the second is busy, the third has room.
        member = watch(2, "--relay-member")
        assert decode_bool_response(sockets[0].request(frame(HEARTBEAT_REQUEST, uuid.uuid4())), HEARTBEAT_RESPONSE)
        cluster.stop(1)
        leader = cluster.leader()
        assert cluster.cli(leader, "put", "after-migration")[:2] == (0, "OK\n")
        for watcher in (captain, member):
            assert watcher.wait_for("after-migration", 10, "stdout"), watcher.text()
            assert watcher.text("stderr").count("Connected to ") == 1, watcher.text()
        cluster.observations.append("Busy replica retained sessions, captain changed upstream without member reconnect")


def failover(cluster: Cluster) -> None:
    cluster.start_all()
    first = cluster.leader()
    first_follower = next(node for node in cluster.nodes if node != first)
    spare = next(node for node in cluster.nodes if node not in (first, first_follower))
    initial = write_id()
    watcher = cluster.command([str(cluster.client), "--timeout-ms", "8000", "--selector", "ordered",
                               cluster.endpoints(first), "subscribe", "raft", "switch"])
    try:
        assert watcher.wait_for("Subscribed", 10, "stdout"), watcher.text()

        previous = write_id()
        assert cluster.cli(first, "put", "before-failover", request_id=previous)[:2] == (0, "OK\n")
        assert watcher.wait_for("before-failover", 10, "stdout"), watcher.text()
        sequences = [eventually(lambda: cluster.committed_index(node, previous), f"node {node + 1} did not apply")
                     for node in cluster.nodes]
        assert len(set(sequences)) == 1, sequences
        # The internal Raft entry starts with the leader's time. It is not part
        # of the request that the SDK can send or of its deduplication hash.
        entries = [rows(Path(str(cluster.db(node)) + ".raft"),
                        "SELECT payload FROM raft_log WHERE idx=?", (sequences[0],))[0][0]
                   for node in cluster.nodes]
        assert len(set(entries)) == 1
        assert entries[0][8:25] == bytes([PUT_REQUEST]) + previous.bytes
        leader_ms = int.from_bytes(entries[0][:8], "big", signed=True)
        clocks = [rows(cluster.db(node), "SELECT applied_time_ms FROM raft_state")[0][0]
                  for node in cluster.nodes]
        assert leader_ms > 0 and clocks == [leader_ms] * 3, (leader_ms, clocks)
        cluster.observations.append(f"replicated admission time {leader_ms} ms at index {sequences[0]}")

        # Acknowledge a new write while only a bare majority is running.
        cluster.stop(spare)
        probe = uuid.uuid4()
        kind, request, hint = decode_body(cluster.request(first_follower, get_request(probe, APP, b"switch")))
        assert kind == 19 and request == probe and hint.i32() == first + 1
        assert hint.i64() > 0 and not hint.remaining()
        assert cluster.cli(first_follower, "put", "quorum-before-election", request_id=initial)[:2] == (0, "OK\n")
        # The stopped node missed this write entirely. The surviving member must have it durably.
        cluster.stop(first)
        cluster.start(spare)
        second = cluster.leader()
        assert second != first
        cluster.observations.append(f"leader {first + 1} terminated, elected {second + 1}")

        assert cluster.cli(second, "get")[:2] == (0, "quorum-before-election\n")
        assert watcher.wait_for("quorum-before-election", 10, "stdout"), watcher.text()
        assert cluster.cli(second, "put", "quorum-before-election", request_id=initial)[:2] == (0, "OK\n")
        assert cluster.cli(second, "put", "conflict", request_id=initial)[0] != 0
        assert cluster.cli(second, "get")[:2] == (0, "quorum-before-election\n")
        stale = cluster.request(second, put_request(write_id(), APP, b"switch", b"stale", expected=sequences[0]))
        assert decode_write(stale, PUT_RESPONSE).status == 2
        current = decode_get(cluster.request(second, get_request(uuid.uuid4(), APP, b"switch")))
        assert current.value == b"quorum-before-election" and current.modified > sequences[0], current
        updated = cluster.request(second, put_request(write_id(), APP, b"switch", b"quorum-after-election",
                                                     expected=current.modified))
        assert decode_write(updated, PUT_RESPONSE).revision > current.modified
        assert watcher.wait_for("quorum-after-election", 10, "stdout"), watcher.text()
        assert watcher.text("stdout").splitlines().count("quorum-before-election") == 1, watcher.text()
        assert watcher.text("stdout").splitlines().count("before-failover") == 1, watcher.text()

        # Keep the elected leader's application socket reachable after losing the majority.
        last_follower = next(node for node in cluster.nodes if node != second)
        cluster.stop(last_follower)
        isolated = write_id()
        decode_retry(cluster.request(second, put_request(isolated, APP, b"unconfirmed", b"minority")), isolated)
        probe = uuid.uuid4()
        decode_retry(cluster.request(second, get_request(probe, APP, b"switch")), probe)
        assert cluster.committed_index(second, isolated) is None, "minority entry reached the state machine"

        cluster.start(first)
        cluster.start(last_follower)
        assert cluster.cli(cluster.leader(), "get")[:2] == (0, "quorum-after-election\n")
    finally:
        watcher.kill()
        cluster.observations.append(watcher.text())


def stale_prevote(cluster: Cluster) -> None:
    cluster.start_all()
    leader = cluster.leader()
    stale, fresh = (leader + 1) % 3, (leader + 2) % 3

    def write(value: bytes) -> int:
        mutation = write_id()
        reply = cluster.request(leader, put_request(mutation, APP, b"election", value))
        index = decode_write(reply, PUT_RESPONSE).revision
        assert index
        eventually(lambda: all(cluster.committed_index(i, mutation) == index for i in cluster.nodes),
                   "a running node missed the election test write")
        return index

    def last(node: int) -> tuple[int, int]:
        return rows(Path(str(cluster.db(node)) + ".raft"),
                    "SELECT term, idx FROM raft_log ORDER BY idx DESC LIMIT 1")[0]

    old = write(b"old")
    cluster.stop(stale)
    current = write(b"current")
    cluster.close()
    term, index = last(stale)
    assert index == old and last(fresh) == (term, current)

    # Start the shorter log first. Its pre-vote cannot win the only other
    # available vote, so only the up-to-date member should advance the term.
    cluster.start(stale)
    time.sleep(0.85)
    cluster.start(fresh)
    elected = cluster.leader()
    next_term, _ = last(elected)
    cluster.observations.append(f"term {term} -> {next_term}, last indices {old} and {current}, "
                                f"elected node {elected + 1}")
    assert elected == fresh and next_term == term + 1, cluster.observations
    state = decode_get(cluster.request(elected, get_request(uuid.uuid4(), APP, b"election")))
    assert state.value == b"current" and state.modified == current, state
    eventually(lambda: rows(cluster.db(stale), "SELECT value FROM configuration") == [(b"current",)],
               "returning member failed to catch up")


def expired_retry(cluster: Cluster) -> None:
    cluster.start_all()
    first = cluster.leader()
    key = b"retry-window"
    # Leave a few seconds of the normal 60 s window. Never change a node's clock.
    issued_ms = time.time_ns() // 1_000_000 - 57_000
    create = put_request(write_id(issued_ms), APP, key, b"old")
    remove = delete_request(write_id(issued_ms), APP, key)
    assert decode_write(cluster.request(first, create), PUT_RESPONSE).revision
    deleted = decode_write(cluster.request(first, remove), DELETE_RESPONSE)
    assert deleted.revision, deleted
    fresh_id = write_id()
    fresh = put_request(fresh_id, APP, key, b"recreated")
    current = decode_write(cluster.request(first, fresh), PUT_RESPONSE)
    assert current.revision > deleted.revision, current
    assert decode_write(cluster.request(first, remove), DELETE_RESPONSE) == deleted

    def results(node):
        return rows(cluster.db(node), "SELECT uuid, log_index FROM request_result ORDER BY log_index")

    eventually(lambda: all(len(results(node)) == 3 for node in cluster.nodes),
               "a replica missed the original results")
    cluster.stop(first)
    leader = cluster.leader()
    time.sleep(max(0, (issued_ms + 60_050 - time.time_ns() // 1_000_000) / 1000))
    visible = decode_get(cluster.request(leader, get_request(uuid.uuid4(), APP, key)))
    assert visible.value == b"recreated" and visible.modified == current.revision, visible
    assert len(results(leader)) == 3, "GET should not collect expired results"

    trigger_id = write_id()
    trigger = put_request(trigger_id, APP, b"other", b"trigger")
    collected = decode_write(cluster.request(leader, trigger), PUT_RESPONSE)
    assert collected.revision, collected
    retained = [(fresh_id.bytes, current.revision), (trigger_id.bytes, collected.revision)]
    assert results(leader) == retained, results(leader)
    for request, response in ((create, PUT_RESPONSE), (remove, DELETE_RESPONSE)):
        result = decode_write(cluster.request(leader, request), response)
        assert result.status == 4, result
    assert decode_write(cluster.request(leader, fresh), PUT_RESPONSE) == current
    visible = decode_get(cluster.request(leader, get_request(uuid.uuid4(), APP, key)))
    assert visible.value == b"recreated" and visible.modified == current.revision, visible

    cluster.start(first)
    eventually(lambda: all(results(node) == retained for node in cluster.nodes),
               "replicas disagree on the collected results after catch-up")
    cluster.observations.append(f"leader {first + 1} -> {leader + 1}, expired PUT and DELETE rejected, "
                                f"revision {current.revision} retained, 2 live results per node")


def log_range(path: Path) -> tuple[int, int]:
    # A fully compacted suffix is empty. Its next slot still follows the checkpoint.
    start, minimum, maximum = rows(path, "SELECT (SELECT value FROM raft_meta WHERE key='start_index'), "
                                         "MIN(idx), MAX(idx) FROM raft_log")[0]
    assert minimum is None or minimum == start, (minimum, start)
    return start, maximum if maximum is not None else start - 1


def empty_log_election(cluster: Cluster) -> None:
    def start_all():
        for node in range(3):
            cluster.start(node, "--snapshot-distance", "1")

    start_all()
    leader = cluster.leader()
    for run in range(2):
        value = bytes([run])
        mutation = write_id()
        result = decode_write(cluster.request(leader, put_request(mutation, APP, b"empty", value)), PUT_RESPONSE)
        assert result.status == 1, result

        def compacted():
            return all(cluster.committed_index(node, mutation) == result.revision
                       and log_range(Path(str(cluster.db(node)) + ".raft")) == (result.revision + 1, result.revision)
                       for node in cluster.nodes)

        eventually(compacted, "the checkpoint did not retire the entire prefix")
        if run == 0:
            cluster.close()
            start_all()
        else:
            cluster.stop(leader)
        leader = cluster.leader()
        current = decode_get(cluster.request(leader, get_request(uuid.uuid4(), APP, b"empty")))
        assert current.value == value and current.modified == result.revision, current


def checkpoint_restart(cluster: Cluster) -> None:
    # A bare filename used to leave every numbered copy behind. A sibling
    # sharing the prefix must not be swept up during startup or compaction.
    db = cluster.directory / "app.db"
    notes = cluster.directory / "app.db.snapshot.notes.txt"
    notes.write_bytes(b"unrelated")
    initial = put_request(write_id(), APP, b"item", b"first")
    original_revision = latest_revision = 0
    for run in range(2):
        child = cluster.command([str(cluster.server), str(cluster.app_ports[0]), db.name,
                                 "--bind", "127.0.0.1", "--id", "1", "--snapshot-distance", "16"])
        cluster.nodes[0] = child
        assert child.wait_for("Listening on", 10), child.text()
        with closing(cluster.connect(0)) as conn:
            result = decode_write(conn.request(initial), PUT_RESPONSE)
            assert result.status == 1 and result.revision, result
            if run == 0:
                original_revision = result.revision
                update = put_request(write_id(), APP, b"item", b"current")
                latest_revision = decode_write(conn.request(update), PUT_RESPONSE).revision
                assert latest_revision > original_revision
            else:
                assert result.revision == original_revision, result
            # Only writes advance the checkpoint. Interleave reads at the same index.
            for i in range(49):
                advance = put_request(write_id(), APP, b"progress", bytes([i]))
                revision = decode_write(conn.request(advance), PUT_RESPONSE).revision
                state = decode_get(conn.request(get_request(uuid.uuid4(), APP, b"item")))
                assert state.value == b"current" and state.modified == latest_revision, state
                assert state.observed == revision, state

        applied, index, term, size = rows(db, "SELECT applied_index, snapshot_log_index, snapshot_log_term, "
                                              "length(snapshot_metadata) FROM raft_state")[0]
        first, last = log_range(Path(str(db) + ".raft"))
        assert 0 <= applied - index < 16 and index >= 48 * (run + 1), (index, applied)
        assert term > 0 and size > 0 and index + 1 == first and last == applied, (term, size, first, last)
        assert notes.read_bytes() == b"unrelated"
        assert list(cluster.directory.glob("*.snapshot.*")) == [notes]
        cluster.observations.append(f"run {run + 1}, checkpoint {index}, term {term}, "
                                    f"{size} bytes of metadata, logs {first}..{last}, no snapshot copies")
        cluster.stop(0)


def snapshot_catchup(cluster: Cluster) -> None:
    cluster.start_all()
    leader = cluster.leader()
    follower = next(node for node in cluster.nodes if node != leader)
    removed_key = b"removed-in-snapshot"
    created = cluster.request(leader, put_request(write_id(), APP, removed_key, b"old"))
    old_revision = decode_write(created, PUT_RESPONSE).revision
    assert old_revision
    seed = write_id()
    assert decode_write(cluster.request(leader, put_request(seed, APP, b"batch", b"seed")), PUT_RESPONSE).revision
    seed_index = eventually(lambda: cluster.committed_index(follower, seed), "follower did not apply the seed")
    identity = rows(cluster.db(follower), "SELECT database_id FROM raft_state")
    cluster.stop(follower)
    stopped_index = log_range(Path(str(cluster.db(follower)) + ".raft"))[1]
    assert stopped_index >= seed_index

    deleted = cluster.request(leader, delete_request(write_id(), APP, removed_key, expected=old_revision))
    deletion_index = decode_write(deleted, DELETE_RESPONSE).revision
    assert deletion_index > stopped_index
    # Force several logical objects, including data absent from the retained suffix.
    payload = bytes(range(256)) * 2048
    large = cluster.request(leader, put_request(write_id(), APP, b"pages", payload))
    large_index = decode_write(large, PUT_RESPONSE).revision
    assert large_index > deletion_index
    publisher = cluster.connect(leader)
    try:
        for index in range(160):
            final = write_id()
            reply = publisher.request(put_request(final, APP, b"batch", str(index).encode("ascii")))
            assert decode_write(reply, PUT_RESPONSE).revision, f"write {index} was rejected"
    finally:
        publisher.close()

    expected = cluster.committed_index(leader, final)
    assert expected is not None
    # Any replica elected after restart must have compacted the deletion itself.
    def compacted(node):
        start, end = log_range(Path(str(cluster.db(node)) + ".raft"))
        return (start, end) if start > large_index else None

    for node in cluster.nodes:
        remaining = eventually(lambda: compacted(node), f"node {node} retained the deletion at {deletion_index}")
        cluster.observations.append(f"follower stopped at index {stopped_index}, node {node} retained {remaining}")
    assert not list(cluster.directory.glob("*.snapshot.*")), "ordinary compaction left a database copy"

    # Establish a live subscription before snapshot installation can start. No
    # entry in the remaining tail will ever mention removed_key again.
    cluster.close()
    cluster.start(follower)
    with closing(cluster.connect(follower, timeout=15)) as watching:
        response = watching.request(subscribe_request(uuid.uuid4(), APP, removed_key))
        assert decode_subscribe(response) == SUBSCRIBED
        old = decode_dispatch(watching.read_frame())
        assert old.state.value == b"old" and old.state.modified == old_revision, old
        watching.send(dispatch_response(old.uuid, True))
        for node in range(3):
            if node != follower:
                cluster.start(node)
        missing = decode_dispatch(watching.read_frame())
        assert missing.state.key == removed_key and missing.state.value is None, missing
        assert missing.state.observed >= deletion_index and missing.state.modified == 0, missing
        watching.send(dispatch_response(missing.uuid, True))
        cluster.observations.append(f"live subscription observed absence at index {missing.state.observed}")

    applied = eventually(lambda: cluster.committed_index(follower, final), "follower did not install snapshot and apply tail")
    assert applied == expected, (applied, expected)
    assert rows(cluster.db(follower), "SELECT database_id FROM raft_state") == identity
    eventually(lambda: not list(cluster.directory.glob("*.snapshot.*")), "transfer files were not released")
    assert rows(cluster.db(follower),
                "SELECT modification_revision, value FROM configuration WHERE application_name=? AND key=?",
                (APP, b"pages")) == [(large_index, payload)]
    cluster.observations.append(f"restored {len(payload)} bytes from index {large_index}, no transfer files remain")
    assert rows(cluster.db(follower),
                "SELECT modification_revision, value FROM configuration WHERE application_name=? AND key=?",
                (APP, b"batch")) == [(expected, b"159")]

    consumer = cluster.connect(follower)
    try:
        # Only the current value is needed, even if the subscriber predates the snapshot.
        response = consumer.request(subscribe_request(uuid.uuid4(), APP, b"batch", known=(seed_index, seed_index)))
        assert decode_subscribe(response) == SUBSCRIBED
        state = decode_dispatch(consumer.read_frame()).state
        assert state.modified == expected and state.value == b"159", state
    finally:
        consumer.close()

    fresh = cluster.command([str(cluster.client), "--timeout-ms", "7000", "--unsubscribe-after", "1",
                             f"127.0.0.1:{cluster.app_ports[follower]}", "subscribe", "raft", "batch"])
    assert fresh.finish(10) == 0 and "Unsubscribed" in fresh.text("stdout"), fresh.text()
    assert "159" in fresh.text("stdout").splitlines(), fresh.text()

    # All processes restart after compaction. The majority can still read and append.
    cluster.close()
    cluster.start_all()
    elected = cluster.leader()
    reply = cluster.request(elected, get_request(uuid.uuid4(), APP, b"batch"))
    assert decode_get(reply).value == b"159"
    # Deduplication survives snapshot installation even after the seed has been overwritten.
    replay = decode_write(cluster.request(elected, put_request(seed, APP, b"batch", b"seed")), PUT_RESPONSE)
    assert replay.revision == seed_index, replay
    assert cluster.committed_index(elected, seed) == seed_index
    current = decode_get(cluster.request(elected, get_request(uuid.uuid4(), APP, b"batch")))
    assert current.modified == expected and current.value == b"159", current
    assert not list(cluster.directory.glob("*.snapshot.*")), "restart recreated a database copy"


def run_raft(server: Path, client: Path, work: Path, env: dict[str, str]) -> list[dict]:
    cases = []
    for name, run in (("raft_rpc_limits", rpc_limits), ("configuration_capacity", configuration_capacity),
                      ("raft_follower_pressure", follower_pressure), ("raft_quorum_pressure", quorum_pressure),
                      ("raft_read_index", read_index), ("raft_two_node_partition", two_node_partition), ("raft_failover", failover),
                      ("replica_routing", replica_routing), ("raft_stale_prevote", stale_prevote),
                      ("raft_expired_retry", expired_retry), ("raft_empty_log_election", empty_log_election),
                      ("raft_checkpoint_restart", checkpoint_restart), ("raft_snapshot_catchup", snapshot_catchup)):
        cluster = Cluster(server, client, work / name, env, members=2 if run is two_node_partition else 3)
        status, detail = "pass", "通过"
        try:
            run(cluster)
        except (AssertionError, EOFError, OSError, ProtocolError, RuntimeError, sqlite3.Error):
            status, detail = "fail", traceback.format_exc().strip()
        finally:
            cluster.close()
        cases.append({"name": name, "status": status, "detail": detail,
                      "commands": cluster.commands, "observations": cluster.observations})
    return cases

"""Exercise single-node behavior through the CLI and framed protocol."""

from __future__ import annotations

import sqlite3
import struct
import time
import traceback
import uuid
from contextlib import ExitStack, closing
from pathlib import Path

from cipple_acceptance.protocol import (
    DELETE_RESPONSE,
    HEARTBEAT_REQUEST,
    HEARTBEAT_RESPONSE,
    PUT_RESPONSE,
    RETRY_RESPONSE,
    SUBSCRIBED,
    SUBSCRIPTION_BUSY,
    SUBSCRIPTION_KEY_TOO_LONG,
    SUBSCRIPTION_LIMIT,
    UNSUBSCRIBE_RESPONSE,
    Conn,
    ProtocolError,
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
    unsubscribe_request,
    write_id,
)
from cipple_acceptance.runtime import Child, cmdline, reserve_ports
from cipple_acceptance.sqlite_obs import format_db

APP = b"acc"


def _case(name: str, status: str, detail: str, commands: list[str], observations: list[str]) -> dict:
    return {
        "name": name,
        "status": status,
        "detail": detail,
        "commands": commands,
        "observations": observations,
    }


def _start_server(binary: Path, db: Path, env: dict[str, str], work: Path) -> tuple[Child, int]:
    port = reserve_ports(1)[0]
    db.parent.mkdir(parents=True, exist_ok=True)
    args = [str(binary), str(port), str(db), "--bind", "127.0.0.1", "--id", "1"]
    child = Child(args, work, env)
    if not child.wait_for("Listening on", 8):
        detail = child.text()
        child.kill()
        raise RuntimeError(detail or "server produced no listening line")
    return child, port


def _cli(binary: Path, args: list[str], env: dict[str, str], work: Path, timeout: float = 12) -> tuple[
    int | None, str, str, str]:
    command = [str(binary), *args]
    child = Child(command, work, env)
    code = child.finish(timeout)
    return code, child.text("stdout"), child.text("stderr"), cmdline(command)


def _endpoint(port: int) -> str:
    return f"127.0.0.1:{port}"


def run_single_node(server_bin: Path, client_bin: Path, work: Path, env: dict[str, str]) -> list[dict]:
    cases: list[dict] = []
    try:
        server, port = _start_server(server_bin, work / "node.db", env, work)
    except Exception as error:
        return [_case("single_node_server", "blocked", "单节点服务没有进入监听。", [], [str(error)])]
    try:
        cases.append(_cli_crud(client_bin, port, env, work))
        cases.append(_cli_empty_value(client_bin, port, env, work))
        cases.append(_conditional_writes(client_bin, port, env, work))
        cases.append(_invalid_write_times(client_bin, port, env, work))
        cases.append(_protocol_bytes_and_subscription(port))
        cases.append(_subscriber_ack(port))
        cases.append(_unchanged_reconnect(port))
        cases.append(_fresh_subscriber(client_bin, port, env, work))
        cases.append(_reconcile_deleted(port))
    finally:
        server.kill()
    cases.append(_cli_options(server_bin, client_bin, env, work))
    cases.append(_cli_unicode(server_bin, client_bin, env, work))
    cases.append(_connection_limits(server_bin, client_bin, env, work))
    cases.append(_wal_pressure(server_bin, env, work))
    cases.append(_database_pair(server_bin, env, work))
    cases.append(_restart(server_bin, client_bin, work / "restart.db", env, work))
    return cases


def _cli_options(server_bin: Path, client_bin: Path, env: dict[str, str], work: Path) -> dict:
    commands, observations = [], []
    try:
        for binary, option in ((server_bin, "--max-configurations"), (client_bin, "--request-id")):
            code, out, error, command = _cli(binary, ["--help"], env, work)
            commands.append(command)
            assert code == 0 and not error and option in out, (code, out, error)
        for flag in ("--max-configurations", "--max-configuration-bytes", "--max-raft-connections",
                     "--raft-rpc-timeout-ms", "--snapshot-distance", "--idle-timeout-ms"):
            code, out, error, command = _cli(server_bin, ["0", "rejected.db", flag, "0"], env, work, timeout=3)
            commands.append(command)
            assert code == 1 and "Listening on" not in out and error, (flag, code, out, error)
            observations.append(error.strip())
        for flags in (["--raft-host", "240.0.0.1"],
                      ["--raft-port", "7101", "--peers", "2@0.0.0.1:7102"],
                      ["--raft-port", "7101", "--peers", "2@127.0.0.1:65536"],
                      ["--raft-port", "7101", "--peers", "2@127.0.0.1:07101"],
                      ["--raft-port", "7101", "--peers", "1@127.0.0.1:7102"]):
            code, out, error, command = _cli(server_bin, ["0", "rejected.db", *flags], env, work, timeout=3)
            commands.append(command)
            assert code == 1 and "Listening on" not in out and error, (flags, code, out, error)
            observations.append(error.strip())
        assert not list(work.glob("rejected.db*")), "invalid startup arguments left a database behind"
        code, out, error, command = _cli(client_bin, ["--timeout-ms", "0", "1", "get", "app", "key"], env, work)
        commands.append(command)
        assert code == 2 and "positive" in error, (code, out, error)
    except (AssertionError, OSError):
        return _case("cli_options", "fail", traceback.format_exc(), commands, observations)
    return _case("cli_options", "pass", "帮助命令成功，非法限额、超时和成员配置在启动前被拒绝。", commands, observations)


def _cli_unicode(server_bin: Path, client_bin: Path, env: dict[str, str], work: Path) -> dict:
    commands = []
    try:
        db = work / "带空格的路径 🚅" / "配置.db"
        app, key, value = "示例", "模式→区域", "上海 λ 🚅"
        child, port = _start_server(server_bin, db, env, work)
        try:
            code, out, error, command = _cli(client_bin, [str(port), "put", app, key, value], env, work)
            commands.append(command)
            assert code == 0 and db.is_file(), (out, error)
            with closing(Conn("127.0.0.1", port)) as conn:
                state = decode_get(conn.request(get_request(uuid.uuid4(), app.encode(), key.encode())))
                assert state.value == value.encode(), state
                reply = conn.request(put_request(write_id(), app.encode(), key.encode(), "重建 🦦".encode()))
                assert decode_write(reply, PUT_RESPONSE).status == 1
            code, out, error, command = _cli(client_bin, [str(port), "get", app, key], env, work)
            commands.append(command)
            assert code == 0 and out == "重建 🦦\n", (out, error)
        finally:
            child.kill()
    except (AssertionError, EOFError, OSError, ProtocolError, RuntimeError):
        return _case("cli_unicode", "fail", traceback.format_exc(), commands, [])
    return _case("cli_unicode", "pass", "非 ASCII 数据库路径可用，命令行和协议按 UTF-8 交换键和值。", commands, [])


def _database_pair(server_bin: Path, env: dict[str, str], work: Path) -> dict:
    commands, observations = [], []
    try:
        foreign = work / "foreign.db.raft"
        with closing(sqlite3.connect(foreign)) as db:
            db.executescript("PRAGMA auto_vacuum=FULL; CREATE TABLE unrelated(id INTEGER);")
        code, out, error, command = _cli(server_bin, ["0", "foreign.db"], env, work, timeout=3)
        commands.append(command)
        assert code == 1 and error and "Listening on" not in out, (code, out, error)
        assert not (work / "foreign.db").exists()
        with closing(sqlite3.connect(foreign)) as db:
            assert db.execute("SELECT name FROM sqlite_schema").fetchall() == [("unrelated",)]
        observations.append("同名的其他 SQLite 数据库保持原样，未创建应用库。")

        first, second, mixed = (work / name for name in ("first.db", "second.db", "mixed.db"))
        revisions = []
        for db in (first, second):
            child, port = _start_server(server_bin, db, env, work)
            try:
                with closing(Conn("127.0.0.1", port)) as conn:
                    reply = conn.request(put_request(write_id(), APP, b"key", db.name.encode()))
                    revisions.append(decode_write(reply, PUT_RESPONSE).revision)
            finally:
                child.kill()
        assert revisions[0] == revisions[1] > 0, revisions
        # Copy SQLite contents including any committed WAL tail, without disturbing either original.
        for source, target in ((second, mixed), (Path(str(first) + ".raft"), Path(str(mixed) + ".raft"))):
            with closing(sqlite3.connect(source)) as src, closing(sqlite3.connect(target)) as dst:
                src.backup(dst)
        args = [str(server_bin), str(reserve_ports(1)[0]), str(mixed), "--id", "1"]
        commands.append(cmdline(args))
        child = Child(args, work, env)
        try:
            assert child.finish(5) == 1 and "same replica" in child.text("stderr"), child.text()
            assert "Listening on" not in child.text("stdout")
            observations.append(child.text())
        finally:
            child.kill()
    except (AssertionError, EOFError, OSError, ProtocolError, RuntimeError, sqlite3.Error):
        return _case("database_pair", "fail", traceback.format_exc(), commands, observations)
    return _case("database_pair", "pass", "拒绝混用提交索引相同的两组独立数据库。", commands, observations)


def _wal_pressure(server_bin: Path, env: dict[str, str], work: Path) -> dict:
    port = reserve_ports(1)[0]
    db = work / "pressure.db"
    args = [str(server_bin), str(port), str(db), "--bind", "127.0.0.1", "--snapshot-distance", "8"]
    commands, observations = [cmdline(args)], []
    server = Child(args, work, env)
    try:
        assert server.wait_for("Listening on", 8), server.text()
        with closing(Conn("127.0.0.1", port, timeout=10)) as conn:
            for path in (db, Path(str(db) + ".raft")):
                wal = Path(str(path) + "-wal")
                with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)) as reader:
                    reader.execute("BEGIN")
                    reader.execute("SELECT count(*) FROM sqlite_master").fetchone()
                    for i in range(80):
                        pending = write_id()
                        request = put_request(pending, APP, b"pressure", bytes([i]) * (1 << 20))
                        reply = conn.request(request)
                        if reply[0] == RETRY_RESPONSE:
                            decode_retry(reply, pending)
                            break
                        assert decode_write(reply, PUT_RESPONSE).status == 1
                    else:
                        raise AssertionError("WAL continued to grow under a pinned reader")
                    high = wal.stat().st_size
                    assert 60 << 20 <= high < 85 << 20, high
                    for _ in range(8):
                        decode_retry(conn.request(request), pending)
                    assert wal.stat().st_size == high, "rejected writes extended the WAL"
                    observations.append(f"{path.name} paused at {high} bytes after {i} writes")

                deadline = time.monotonic() + 5
                while time.monotonic() < deadline:
                    reply = conn.request(request)
                    if reply[0] != RETRY_RESPONSE:
                        assert decode_write(reply, PUT_RESPONSE).status == 1
                        assert wal.stat().st_size < high
                        break
                    time.sleep(0.1)
                else:
                    raise AssertionError("writes did not resume after the reader exited")
    except (AssertionError, EOFError, OSError, ProtocolError, ValueError, RuntimeError, sqlite3.Error):
        return _case("wal_pressure", "fail", traceback.format_exc(), commands, observations + [server.text()])
    finally:
        server.kill()
    return _case("wal_pressure", "pass", "两个数据库均能在长读期间暂停接收，读者退出后恢复。", commands, observations)


def _connection_limits(server_bin: Path, client_bin: Path, env: dict[str, str], work: Path) -> dict:
    port = reserve_ports(1)[0]
    server = [str(server_bin), str(port), "limits.db", "--bind", "127.0.0.1",
              "--max-connections", "4", "--max-subscriptions-per-connection", "2",
              "--max-subscriptions", "3", "--max-subscription-key-bytes", "6",
              "--max-buffer-bytes", "4096", "--idle-timeout-ms", "1500"]
    client = [str(client_bin), "--heartbeat-ms", "250", "--unsubscribe-after", "2",
              _endpoint(port), "subscribe", "acc", "cli"]
    commands = [cmdline(server), cmdline(client)]
    observations = []

    def connect():
        return closing(Conn("127.0.0.1", port, timeout=3))

    def heartbeat(conn: Conn) -> None:
        reply = conn.request(frame(HEARTBEAT_REQUEST, uuid.uuid4()))
        assert decode_bool_response(reply, HEARTBEAT_RESPONSE)

    def watch(conn: Conn, key: bytes) -> int:
        return decode_subscribe(conn.request(subscribe_request(uuid.uuid4(), APP, key, known=(0, 0))))

    def expect_closed(conn: Conn) -> None:
        try:
            conn.read_frame(0.5)
        except (EOFError, ConnectionError):
            return
        raise AssertionError("expected the server to close this connection")

    try:
        with ExitStack() as stack:
            service = Child(server, work, env)
            stack.callback(service.kill)
            assert service.wait_for("Listening on", 8), service.text()
            live = stack.enter_context(connect())
            holder = stack.enter_context(connect())
            assert watch(live, b"one") == watch(live, b"two") == SUBSCRIBED
            assert watch(holder, b"one") == SUBSCRIBED
            assert watch(live, b"one") == SUBSCRIBED
            assert watch(live, b"new") == SUBSCRIPTION_LIMIT
            assert watch(holder, b"long") == SUBSCRIPTION_KEY_TOO_LONG
            assert watch(holder, b"new") == SUBSCRIPTION_BUSY
            watcher = Child(client, work, env)
            stack.callback(watcher.kill)
            assert watcher.wait_for("capacity exhausted", 3), watcher.text()
            with connect() as fourth:
                heartbeat(fourth)
                with connect() as overflow:
                    expect_closed(overflow)
                fourth.send(struct.pack(">i", 4097))
                expect_closed(fourth)
            observations.append("连接满时只拒绝新连接，重复订阅不额外计数，三类拒绝可区分。")

            heartbeat(holder)
            holder.send(struct.pack(">i", 3840))
            time.sleep(0.1)
            with connect() as probe:
                heartbeat(probe)
                probe.send(struct.pack(">i", 257))
                expect_closed(probe)
            for i in range(6):
                time.sleep(0.3)
                heartbeat(live)
                if i == 2:
                    holder.send(b"x")
            expect_closed(holder)
            assert watcher.wait_for("<absent>", 5), watcher.text()
            observations.append("半帧占用共享额度，零星字节不能续期。名额释放后客户端自动完成注册。")

            # Let the raw connection expire and verify that the CLI survives on heartbeats alone.
            time.sleep(2)
            expect_closed(live)
            with connect() as writer:
                assert watch(writer, b"one") == watch(writer, b"two") == SUBSCRIBED
                reply = writer.request(put_request(write_id(), APP, b"cli", b"updated"))
                assert decode_write(reply, PUT_RESPONSE).status == 1
            assert watcher.finish(4) == 0, watcher.text()
            assert watcher.text("stdout").splitlines() == [
                "Subscribed", "<absent>", "updated", "Unsubscribed"], watcher.text()
            assert watcher.text("stderr").count("capacity exhausted") == 1, watcher.text()
            assert "Disconnected" not in watcher.text("stderr"), watcher.text()
            observations.append("静默连接释放两个订阅，CLI 在原连接上收到更新并成功退订。")
    except Exception:
        return _case("connection_limits", "fail", traceback.format_exc(), commands, observations)
    return _case("connection_limits", "pass", "连接和订阅按副本限额，超时回收后可重用。", commands, observations)


def _cli_crud(client_bin: Path, port: int, env: dict[str, str], work: Path) -> dict:
    endpoint = _endpoint(port)
    base = write_id()
    commands: list[str] = []
    observations: list[str] = []

    def run(args: list[str]) -> tuple[int | None, str, str]:
        code, out, err, command = _cli(client_bin, ["--timeout-ms", "8000", *args], env, work)
        commands.append(command)
        observations.append(f"exit={code} stdout={out!r} stderr={err.strip()!r}")
        return code, out, err

    code, out, _err = run(["--request-id", str(base), endpoint, "put", "acc", "fold", "a-x-x-b"])
    if code != 0 or out != "OK\n":
        return _case("cli_crud", "fail", "全量写入没有返回 OK。", commands, observations)
    code, out, err = run([endpoint, "get", "acc", "fold"])
    if code != 0 or out != "a-x-x-b\n":
        return _case("cli_crud", "fail", "全量写入后读回的值不一致。", commands, observations)
    code, out, _err = run([endpoint, "put", "acc", "fold", "new"])
    if code != 0 or out != "OK\n":
        return _case("cli_crud", "fail", "覆盖写入失败。", commands, observations)
    code, out, _err = run([endpoint, "get", "acc", "fold"])
    if code != 0 or out != "new\n":
        return _case("cli_crud", "fail", "覆盖写入后未返回新值。", commands, observations)
    code, out, _err = run(["--request-id", str(write_id()), endpoint, "delete", "acc", "fold"])
    if code != 0:
        return _case("cli_crud", "fail", "删除没有返回 OK。", commands, observations)
    code, out, err = run([endpoint, "get", "acc", "fold"])
    if code == 0 or "Configuration not found" not in err:
        return _case("cli_crud", "fail", "删除后的键仍然可见。", commands, observations)
    return _case(
        "cli_crud",
        "pass",
        "CLI 完成了写入、覆盖、读回和删除。",
        commands,
        observations,
    )


def _cli_empty_value(client_bin: Path, port: int, env: dict[str, str], work: Path) -> dict:
    endpoint = _endpoint(port)
    commands: list[str] = []
    observations: list[str] = []

    def run(*args: str) -> tuple[int | None, str, str]:
        code, out, err, command = _cli(client_bin, ["--timeout-ms", "8000", endpoint, *args], env, work)
        commands.append(command)
        observations.append(f"exit={code} stdout={out!r} stderr={err.strip()!r}")
        return code, out, err

    code, _, err = run("get", "acc", "empty")
    if code != 1 or "Configuration not found" not in err:
        return _case("cli_empty_value", "fail", "读取尚未写入的键没有报告配置不存在。", commands, observations)
    code, out, _ = run("put", "acc", "empty", "")
    if code != 0 or out != "OK\n":
        return _case("cli_empty_value", "fail", "空字符串写入失败。", commands, observations)
    code, out, _ = run("get", "acc", "empty")
    if code != 0 or out != "\n":
        return _case("cli_empty_value", "fail", "已写入的空字符串没有原样读回。", commands, observations)
    return _case("cli_empty_value", "pass", "CLI 可以区分空字符串和缺失的配置。", commands, observations)


def _conditional_writes(client_bin: Path, port: int, env: dict[str, str], work: Path) -> dict:
    commands, observations = [], []
    endpoint = _endpoint(port)
    key = b"conditional"

    def run(*args: str, status: int = 0) -> tuple[str, str]:
        code, out, err, command = _cli(client_bin, ["--verbose", *args], env, work)
        commands.append(command)
        observations.append(f"exit={code} stdout={out!r} stderr={err.strip()!r}")
        assert code == status, observations[-1]
        return out, err

    try:
        with closing(Conn("127.0.0.1", port)) as conn:
            create_id = write_id()
            create = ["--request-id", str(create_id), "--if-absent", endpoint, "put", "acc", "conditional", "first"]
            out, err = run(*create)
            assert f"Write request ID {create_id}\n" in err, err
            current = decode_get(conn.request(get_request(uuid.uuid4(), APP, key)))
            assert current.value == b"first" and current.observed == current.modified
            assert out == "OK\n" and f"Committed revision {current.modified}\n" in err, err
            out, err = run(endpoint, "get", "acc", "conditional")
            assert out == "first\n" and f"modification revision {current.modified}\n" in err, err
            _, err = run("--if-absent", endpoint, "put", "acc", "conditional", "second", status=1)
            assert "Version conflict" in err, err
            _, err = run("--request-id", str(create_id), endpoint, "put", "acc", "conditional", "first", status=1)
            assert "Request UUID already used" in err, err
            match = ["--if-revision", str(current.modified), endpoint]
            run(*match, "put", "acc", "conditional", "second")
            _, err = run(*match, "delete", "acc", "conditional", status=1)
            assert "Version conflict" in err, err
            second = decode_get(conn.request(get_request(uuid.uuid4(), APP, key)))
            assert second.value == b"second" and second.modified > current.modified, second
            run("--if-revision", str(second.modified), endpoint, "delete", "acc", "conditional")
            _, err = run(*create)
            assert f"Committed revision {current.modified}\n" in err, err
            assert decode_get(conn.request(get_request(uuid.uuid4(), APP, key))).value is None
            _, generated = run("--if-absent", endpoint, "put", "acc", "conditional", "third")
            issued = uuid.UUID(generated.split("Write request ID ", 1)[1].splitlines()[0])
            assert issued.version == 7, generated
            run("--request-id", str(uuid.uuid4()), endpoint, "delete", "acc", "conditional", status=2)
            run("--if-revision", "0", endpoint, "delete", "acc", "conditional", status=2)
            run("--if-absent", "--if-revision", "1", endpoint, "delete", "acc", "conditional", status=2)
            run("--if-absent", endpoint, "get", "acc", "conditional", status=2)
    except AssertionError as error:
        return _case("conditional_writes", "fail", str(error), commands, observations)
    return _case("conditional_writes", "pass", "条件写入、旧版本拒绝、UUID 冲突与原结果重试符合预期。", commands, observations)


def _invalid_write_times(client_bin: Path, port: int, env: dict[str, str], work: Path) -> dict:
    key = b"deadline"
    commands, observations = [], []
    try:
        with closing(Conn("127.0.0.1", port)) as conn:
            original = decode_write(conn.request(put_request(write_id(), APP, key, b"kept")), PUT_RESPONSE)
            assert original.revision, original
            now_ms = time.time_ns() // 1_000_000
            expired, future = write_id(now_ms - 61_000), write_id(now_ms + 60_000)
            for request_id, expected in ((expired, 4), (future, 5), (uuid.uuid4(), 5)):
                result = decode_write(conn.request(delete_request(request_id, APP, key)), DELETE_RESPONSE)
                observations.append(f"{request_id} returned {result}")
                assert result.status == expected, observations[-1]
            for request_id, message in ((expired, "Write request expired"), (future, "Invalid write timestamp")):
                args = ["--request-id", str(request_id), _endpoint(port), "delete", "acc", key.decode()]
                code, out, err, command = _cli(client_bin, args, env, work)
                commands.append(command)
                observations.append(f"exit={code} stdout={out!r} stderr={err.strip()!r}")
                assert code == 1 and message in err, observations[-1]
            current = decode_get(conn.request(get_request(uuid.uuid4(), APP, key)))
            assert current.value == b"kept" and current.modified == original.revision, current
    except AssertionError as error:
        return _case("invalid_write_times", "fail", str(error), commands, observations)
    return _case("invalid_write_times", "pass", "服务端拒绝过期、时间过于超前和缺少时间戳的写入，原值与版本不变。",
                 commands, observations)


def _protocol_bytes_and_subscription(port: int) -> dict:
    observations: list[str] = []
    writer = Conn("127.0.0.1", port)
    reader = Conn("127.0.0.1", port)
    try:
        nul_id = write_id()
        body = writer.request(put_request(nul_id, APP, b"nul", b"a\x00b"))
        if not decode_write(body, PUT_RESPONSE).revision:
            return _case("protocol_subscription", "fail", "含 NUL 的写入被拒绝。", [], observations)
        reply = decode_get(writer.request(get_request(uuid.uuid4(), APP, b"nul")))
        observations.append(f"nul visible={reply.value!r}")
        if reply.value != b"a\x00b":
            return _case("protocol_subscription", "fail", "含 NUL 的值没有按长度前缀原样读回。", [], observations)

        subscribed = decode_subscribe(reader.request(subscribe_request(uuid.uuid4(), APP, b"live"))) == SUBSCRIBED
        observations.append(f"subscribe={subscribed}")
        if not subscribed:
            return _case("protocol_subscription", "fail", "会话内订阅被拒绝。", [], observations)
        initial = decode_dispatch(reader.read_frame(3))
        assert initial.state.value is None and initial.state.modified == 0, initial
        reader.send(dispatch_response(initial.uuid, True))
        writer.request(put_request(write_id(), APP, b"live", b"one"))
        dispatch = decode_dispatch(reader.read_frame(3))
        observations.append(f"dispatch value={dispatch.state.value!r} revision={dispatch.state.modified}")
        reader.send(dispatch_response(dispatch.uuid, True))
        if dispatch.state.value != b"one":
            return _case("protocol_subscription", "fail", "订阅者没有收到本次写入。", [], observations)
        writer.request(put_request(write_id(), APP, b"other", b"nope"))
        try:
            stray = reader.read_frame(0.4)
        except (TimeoutError, OSError):
            stray = None
        if stray is not None:
            return _case("protocol_subscription", "fail", "其他键的写入推进了这条订阅。", [], [str(stray[:40])])
        if not decode_bool_response(
                reader.request(unsubscribe_request(uuid.uuid4(), APP, b"live")), UNSUBSCRIBE_RESPONSE
        ):
            return _case("protocol_subscription", "fail", "退订被拒绝。", [], observations)
        writer.request(put_request(write_id(), APP, b"live", b"two"))
        try:
            after = reader.read_frame(0.4)
        except (TimeoutError, OSError):
            after = None
        if after is not None:
            return _case("protocol_subscription", "fail", "退订之后仍然收到推送。", [], observations)
        return _case(
            "protocol_subscription",
            "pass",
            "长度前缀保留 NUL；会话内订阅只接收目标键，退订后停止推送。",
            [],
            observations,
        )
    finally:
        writer.close()
        reader.close()


def _subscriber_ack(port: int) -> dict:
    """Hold one ACK while several writes commit, then verify only the latest is sent."""
    key = b"ack"
    with closing(Conn("127.0.0.1", port)) as writer, closing(Conn("127.0.0.1", port)) as reader:
        def put(value: bytes) -> None:
            assert decode_write(writer.request(put_request(write_id(), APP, key, value)), PUT_RESPONSE).revision

        put(b"one")
        assert decode_subscribe(reader.request(subscribe_request(uuid.uuid4(), APP, key))) == SUBSCRIBED
        first = decode_dispatch(reader.read_frame())
        assert first.state.value == b"one"
        for value in (b"two", b"three", b"four"):
            put(value)
        try:
            reader.read_frame(0.15)
            raise AssertionError("multiple states in flight")
        except TimeoutError:
            pass
        reader.send(dispatch_response(first.uuid, True))
        latest = decode_dispatch(reader.read_frame())
        assert latest.state.value == b"four" and latest.state.modified > first.state.observed, latest
        reader.send(dispatch_response(latest.uuid, False))
        put(b"five")
        retry = decode_dispatch(reader.read_frame())
        assert retry.state.value == b"five" and retry.uuid != latest.uuid, retry
        # A missing ACK on a direct-only session must eventually force reconnection.
        try:
            reader.read_frame(4)
            raise AssertionError("unacknowledged direct session received another frame")
        except (ConnectionResetError, EOFError):
            pass
        with closing(Conn("127.0.0.1", port)) as restored:
            request = subscribe_request(uuid.uuid4(), APP, key,
                                        known=(first.state.observed, first.state.modified))
            assert decode_subscribe(restored.request(request)) == SUBSCRIBED
            final = decode_dispatch(restored.read_frame())
            assert final.state.value == b"five" and final.state.modified == retry.state.modified
            restored.send(dispatch_response(final.uuid, True))
    return _case("subscriber_ack", "pass", "等待确认期间合并多次更新，拒绝后重试最新值，丢失回执后重连。", [],
                 [f"observed revisions: {first.state.observed}, {latest.state.observed}, {final.state.observed}"])


def _unchanged_reconnect(port: int) -> dict:
    key, value = b"reconnect", b"same"
    with closing(Conn("127.0.0.1", port)) as writer, closing(Conn("127.0.0.1", port)) as reader:
        first = put_request(write_id(), APP, key, value, expected=0)
        original = decode_write(writer.request(first), PUT_RESPONSE)
        assert original.revision
        assert decode_write(writer.request(put_request(write_id(), APP, b"other", b"advance")), PUT_RESPONSE).revision
        known = decode_get(writer.request(get_request(uuid.uuid4(), APP, key)))
        assert known.modified == original.revision
        assert known.observed > known.modified
        request = subscribe_request(uuid.uuid4(), APP, key, known=(known.observed, known.modified))
        assert decode_subscribe(reader.request(request)) == SUBSCRIBED
        assert decode_write(writer.request(first), PUT_RESPONSE) == original
        stale = put_request(write_id(), APP, key, b"conflict", expected=known.observed)
        assert decode_write(writer.request(stale), PUT_RESPONSE).status == 2
        try:
            reader.read_frame(0.25)
            raise AssertionError("unchanged state generated a duplicate dispatch")
        except TimeoutError:
            pass
        # A new committed write with the same bytes has its own modification revision.
        next_write = put_request(write_id(), APP, key, value, expected=known.modified)
        latest = decode_write(writer.request(next_write), PUT_RESPONSE)
        assert latest.revision > known.observed
        update = decode_dispatch(reader.read_frame())
        assert update.state.value == value and update.state.modified == latest.revision, update
        reader.send(dispatch_response(update.uuid, True))
    return _case("unchanged_reconnect", "pass", "原版本重连和幂等重试保持静默，新版本即使内容相同也会送达。",
                 [], [f"original={original.revision}, replacement={latest.revision}"])


def _fresh_subscriber(client_bin: Path, port: int, env: dict[str, str], work: Path) -> dict:
    endpoint = _endpoint(port)
    commands, observations = [], []
    client_dir = work / "fresh-client"
    client_dir.mkdir()
    with closing(Conn("127.0.0.1", port)) as writer:
        def put(value: bytes) -> int:
            result = decode_write(writer.request(put_request(write_id(), APP, b"mask", value)), PUT_RESPONSE)
            assert result.revision
            return result.revision

        def observe(expected: str, revision: int | None = None) -> None:
            args = ["--verbose", "--unsubscribe-after", "1", endpoint, "subscribe", "acc", "mask"]
            code, out, err, cmd = _cli(client_bin, args, env, client_dir)
            commands.append(cmd)
            observations.append(f"exit={code} stdout={out!r} stderr={err.strip()!r}")
            assert code == 0 and out.splitlines() == ["Subscribed", expected, "Unsubscribed"], observations

            assert "Observed revision " in err
            if revision is None:
                assert "modification revision" not in err
            else:
                assert f"modification revision {revision}\n" in err

        observe("initial", put(b"initial"))
        put(b"superseded")
        assert decode_write(writer.request(delete_request(write_id(), APP, b"mask")), DELETE_RESPONSE).revision
        observe("<absent>")
        observe("recreated", put(b"recreated"))
    assert not list(client_dir.glob("*.db*"))
    return _case("fresh_subscriber", "pass", "客户端重启后直接获得当前状态，覆盖值未回放，无本地数据库。",
                 commands, observations)


def _reconcile_deleted(port: int) -> dict:
    key = b"deleted-offline"
    with closing(Conn("127.0.0.1", port)) as writer, closing(Conn("127.0.0.1", port)) as reader:
        assert decode_write(writer.request(put_request(write_id(), APP, key, b"old")), PUT_RESPONSE).revision
        old = decode_get(writer.request(get_request(uuid.uuid4(), APP, key)))
        assert decode_write(writer.request(delete_request(write_id(), APP, key)), DELETE_RESPONSE).revision
        newer = decode_get(writer.request(get_request(uuid.uuid4(), APP, b"unrelated")))
        ahead = uuid.uuid4()
        decode_retry(reader.request(subscribe_request(ahead, APP, key, known=(newer.observed + 500, old.modified))),
                     ahead)
        request = subscribe_request(uuid.uuid4(), APP, key, known=(old.observed, old.modified))
        assert decode_subscribe(reader.request(request)) == SUBSCRIBED
        absent = decode_dispatch(reader.read_frame())
        assert absent.state.value is None and absent.state.observed >= newer.observed, absent
        reader.send(dispatch_response(absent.uuid, True))
        assert decode_write(writer.request(put_request(write_id(), APP, key, b"new")), PUT_RESPONSE).revision
        current = decode_dispatch(reader.read_frame())
        assert current.state.modified > absent.state.observed and current.state.value == b"new"
        reader.send(dispatch_response(current.uuid, True))
    return _case("offline_deletion", "pass", "落后副本要求重试，已追赶的副本确认删除并推送重建后的值。", [],
                 [f"old={old.modified}, absent through={absent.state.observed}, new={current.state.modified}"])


def _restart(server_bin: Path, client_bin: Path, db: Path, env: dict[str, str], work: Path) -> dict:
    commands: list[str] = []
    observations: list[str] = []
    try:
        server, port = _start_server(server_bin, db, env, work)
    except Exception as error:
        return _case("durable_restart", "blocked", "重启用例的服务没有监听。", [], [str(error)])
    request_id = write_id()
    try:
        code, out, err, command = _cli(
            client_bin,
            ["--request-id", str(request_id), "--timeout-ms", "8000", _endpoint(port), "put", "acc", "keep", "kept"],
            env,
            work,
        )
        commands.append(command)
        observations.append(f"put exit={code} stdout={out!r} stderr={err.strip()!r}")
        if code != 0:
            return _case("durable_restart", "fail", "崩溃前的写入没有成功。", commands, observations)
    finally:
        server.kill()
    observations.append("server killed after OK; database file retained")
    try:
        server, port = _start_server(server_bin, db, env, work)
    except Exception as error:
        observations.append(str(error))
        return _case("durable_restart", "fail", "保留数据库后的重启没有进入监听。", commands, observations)
    try:
        code, out, err, command = _cli(
            client_bin, ["--timeout-ms", "8000", _endpoint(port), "get", "acc", "keep"], env, work
        )
        commands.append(command)
        observations.append(f"get exit={code} stdout={out!r} stderr={err.strip()!r}")
        observations.append(format_db(db))
        if out != "kept\n":
            return _case("durable_restart", "fail", "重启后没有读回崩溃前已确认的值。", commands, observations)
        return _case(
            "durable_restart",
            "pass",
            "写入返回成功之后进程被终止，原数据库重新打开仍能读回该值。",
            commands,
            observations,
        )
    finally:
        server.kill()

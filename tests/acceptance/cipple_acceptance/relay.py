from __future__ import annotations

from contextlib import ExitStack, closing
from pathlib import Path
import struct
import traceback
import uuid

from .protocol import (
    Conn, RETRY_RESPONSE, PUT_RESPONSE, decode_write, put_request, write_id, SUBSCRIBED, UNSUBSCRIBE_RESPONSE, decode_body, decode_bool_response, decode_dispatch,
    decode_subscribe, dispatch_response, frame, subscribe_request, unsubscribe_request,
)
from .runtime import Child, cmdline, reserve_ports

JOIN, ROUTE, HELLO, WELCOME = 26, 27, 29, 30


def run_relay(server: Path, client: Path, work: Path, env: dict[str, str]) -> list[dict]:
    work.mkdir(parents=True, exist_ok=True)
    results = []
    for name, limit in [("subscription_relay", 1), ("member_admission", 2)]:
        port = reserve_ports(1)[0]
        endpoint = f"127.0.0.1:{port}"
        commands, observations = [], []

        def launch(binary, *args):
            command = [str(binary), *args]
            commands.append(cmdline(command))
            child = Child(command, work, env)
            stack.callback(child.kill)
            return child

        def watch(*flags):
            child = launch(client, *flags, endpoint, "subscribe", "relay", "config")
            assert child.wait_for("Subscribed", 8, "stdout"), child.text()
            return child

        def publish(value, *watchers):
            publisher = launch(client, endpoint, "put", "relay", "config", value)
            assert publisher.finish(8) == 0, publisher.text()
            for watcher in watchers:
                assert watcher.wait_for(value, 10, "stdout"), watcher.text()
            observations.append(f"{len(watchers)} subscribers received {value}")

        status = "pass"
        try:
            with ExitStack() as stack:
                service = launch(server, str(port), name + ".db", "--max-connections", "2",
                                 "--max-subscriptions", str(limit))
                assert service.wait_for("Listening on", 8), service.text()
                captain = watch("--relay-port", "0")
                if limit == 1:
                    first = watch("--relay-member")
                    second = watch("--relay-port", "0")
                    publish("shared", captain, first, second)
                    first.kill()
                    captain.kill()
                    publish("rejoined", second)
                    third = watch("--relay-member")
                    publish("promoted", second, third)
                    detail = "One upstream subscription, two server connections including the writer, candidate promotion."
                else:
                    with closing(Conn("127.0.0.1", port)) as bootstrap:
                        request = uuid.uuid4()
                        kind, reply, route = decode_body(bootstrap.request(frame(JOIN, request, struct.pack(">II?", 0, 0, False))))
                        assert kind == ROUTE and reply == request and route.u8() == 2
                        host, listener, token = route.text(), route.i32(), route.uid()
                        peer = stack.enter_context(closing(Conn(host, listener)))
                        assert decode_body(peer.request(frame(HELLO, token)))[:2] == (WELCOME, token)
                    with closing(Conn(host, listener)) as replay:
                        try:
                            replay.request(frame(HELLO, token))
                            raise AssertionError("token reused")
                        except (EOFError, ConnectionResetError, ConnectionAbortedError):
                            pass
                    for key in (b"first", b"second"):
                        topic = b"relay", key
                        assert decode_subscribe(peer.request(subscribe_request(uuid.uuid4(), *topic))) == SUBSCRIBED
                        initial = decode_dispatch(peer.read_frame())
                        assert initial.state.key == key and initial.state.value is None
                        peer.send(dispatch_response(initial.uuid, False))
                        retry = decode_dispatch(peer.read_frame())
                        assert retry.uuid != initial.uuid and retry.state.key == key
                        peer.send(dispatch_response(retry.uuid, True))
                        reply = peer.request(unsubscribe_request(uuid.uuid4(), *topic))
                        assert decode_bool_response(reply, UNSUBSCRIBE_RESPONSE)
                    # Only another key changed. The cached absence is older than the
                    # member's observation, so admission needs a fresh ReadIndex.
                    with closing(Conn("127.0.0.1", port)) as writer:
                        result = decode_write(writer.request(put_request(write_id(), b"relay", b"other", b"v")), PUT_RESPONSE)
                        assert result.status == 1
                    subscribe = subscribe_request(uuid.uuid4(), b"relay", b"config", known=(result.revision, 0))
                    assert decode_subscribe(peer.request(subscribe, 8)) == SUBSCRIBED
                    ahead = uuid.uuid4()
                    future = subscribe_request(ahead, b"relay", b"config", known=(result.revision + 10000, 0))
                    assert decode_body(peer.request(future, 8))[:2] == (RETRY_RESPONSE, ahead)
                    # A rejected member cannot force the captain to switch to direct mode.
                    assert decode_subscribe(peer.request(subscribe_request(uuid.uuid4(), b"relay", b"config",
                                                                          known=(result.revision, 0)))) == SUBSCRIBED
                    service.kill()
                    service = launch(server, str(port), name + ".db", "--max-connections", "2",
                                     "--max-subscriptions", str(limit))
                    assert service.wait_for("Listening on", 8), service.text()
                    publish("after-restart", captain)
                    latest = decode_dispatch(peer.read_frame(5))
                    assert latest.state.value == b"after-restart" and latest.state.modified > result.revision
                    peer.send(dispatch_response(latest.uuid, True))
                    detail = "Single-use token, NACK retry, upstream unsubscribe, newer observation and server restart."
        except Exception:
            status, detail = "fail", traceback.format_exc().strip()
        results.append(dict(name=name, status=status, detail=detail, commands=commands, observations=observations))
    return results

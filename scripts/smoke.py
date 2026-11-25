#!/usr/bin/env python3
"""Exercise the built gateway using only TCP and public HTTP interfaces."""

import argparse
from contextlib import contextmanager
import json
from pathlib import Path
import select
import socket
import subprocess
import time
from urllib.error import HTTPError
from urllib.request import Request, urlopen


ROOT = Path(__file__).resolve().parents[1]
FIXTURE = ROOT / "fixtures" / "loopback-policy.json"


def check(ok, detail):
    if not ok:
        raise AssertionError(detail)


@contextmanager
def gateway(binary, fixture=FIXTURE):
    command = [
        str(Path(binary).resolve()), "-data", "127.0.0.1:0",
        "-control", "127.0.0.1:0", "-config", str(Path(fixture).resolve()),
    ]
    with subprocess.Popen(command, stdout=subprocess.PIPE, text=True) as proc:
        try:
            ready, _, _ = select.select([proc.stdout], [], [], 6)
            check(ready, "startup notice was missing")
            startup = json.loads(proc.stdout.readline())
            check(startup["pid"] == proc.pid, "startup PID does not match process")
            yield startup
        finally:
            if proc.poll() is None:
                proc.terminate()
            try:
                code = proc.wait(timeout=6)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
                raise AssertionError("gateway did not shut down within six seconds")
            check(code == 0, ("gateway exit code", code))


def http(control, path, method="GET", value=None, status=200):
    body = None if value is None else json.dumps(value).encode()
    request = Request(
        f"http://{control}{path}", data=body, method=method,
        headers={"Content-Type": "application/json"},
    )
    try:
        response = urlopen(request, timeout=4)
    except HTTPError as error:
        response = error
    with response:
        result = json.load(response)
        check(response.code == status, (path, response.code, result))
        return result


def connect(startup):
    host, port = startup["data"].rsplit(":", 1)
    conn = socket.create_connection((host, int(port)), timeout=4)
    conn.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    return conn


def send(conn, op, **fields):
    message = {"op": op, **fields}
    conn.sendall(json.dumps(message, separators=(",", ":")).encode() + b"\n")


def take(reader, message_type):
    line = reader.readline()
    check(line, f"connection ended before {message_type}")
    message = json.loads(line)
    check(message["type"] == message_type, (message_type, message))
    return message, len(line)


def ack(conn, reader, frame, outcome="accepted"):
    send(conn, "ack", batch=frame["batch"], last_seq=frame["last_seq"])
    reply, _ = take(reader, "receipt")
    check(reply["outcome"] == outcome and reply["batch"] == frame["batch"], reply)


def smoke(startup):
    control = startup["control"]
    initial = http(control, "/policy")
    with connect(startup) as conn, conn.makefile("rb") as reader:
        send(conn, "hello", version=1, label="public-smoke")
        welcome, _ = take(reader, "welcome")
        session = welcome["session"]
        window = http(control, "/windows", "POST", {
            "name": "smoke", "session": session,
        }, status=201)
        data_bytes = 0
        send(conn, "pub", stream="quiet", seq=2, payload="premature")
        failure, _ = take(reader, "error")
        check(failure["code"] == "sequence" and failure["expected_seq"] == 1, failure)
        started = time.monotonic_ns()
        send(conn, "pub", stream="quiet", seq=1, payload="one")
        old, count = take(reader, "data")
        first_us = (time.monotonic_ns() - started) // 1000
        data_bytes += count
        check(old["first_seq"] == old["last_seq"] == 1 and old["generation"] == initial["generation"], old)
        check(old["records"] == [{"seq": 1, "payload": "one"}], old)
        ack(conn, reader, old)
        ack(conn, reader, old, "duplicate")

        config = initial["config"]
        config["default"].update(mode="deadline", window_ms=35, max_age_ms=90)
        payload = {"expected_generation": initial["generation"], "config": config}
        changed = http(control, "/policy", "PUT", payload)
        http(control, "/policy", "PUT", payload, status=409)
        started = time.monotonic_ns()
        send(conn, "pub", stream="quiet", seq=2, payload="two")
        new, count = take(reader, "data")
        second_us = (time.monotonic_ns() - started) // 1000
        data_bytes += count
        check(new["first_seq"] == new["last_seq"] == 2 and new["generation"] == changed["generation"], new)
        ack(conn, reader, new)
        send(conn, "ping", token="same-connection")
        pong, _ = take(reader, "pong")
        check(pong["session"] == session and pong["token"] == "same-connection", pong)
        process = http(control, "/runtime/process")
        check(process["pid"] == welcome["pid"] == http(control, "/health")["pid"], process)
        report = http(control, f"/windows/{window['id']}/end", "POST")["sample"]
        check(report["counts"]["confirmed_records"] == 2, report)
        check(report["counts"]["accepted_records"] == 2, report)
        check(report["counts"]["rejected_records"] == 1 and report["counts"]["connections_lost"] == 0, report)
        check(report["io"]["data"]["bytes"] == data_bytes and report["io"]["data"]["calls"] >= 2, report)
        check(report["began_active"] and report["ended_active"], report)

        send(conn, "close")
        take(reader, "draining")
        bye, _ = take(reader, "bye")
        check(bye["code"] == "drained", bye)
    return {"pid": process["pid"], "session": session, "received_us": [first_us, second_us], "window": report}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", default="./bin/flushmeter")
    args = parser.parse_args()
    with gateway(args.binary) as startup:
        print(json.dumps(smoke(startup), sort_keys=True))


if __name__ == "__main__":
    main()

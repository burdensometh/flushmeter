#!/usr/bin/env python3
"""End-to-end check for the three-stage runtime backlog report.

Drives a real flushmeter binary over TCP and the public HTTP control plane:
  * records still aggregating in an open batch,
  * sealed batches blocked waiting for a single in-flight send credit,
  * a fully sent batch waiting for its receipt.

Verifies counts and oldest wait times at one report instant, the
count-once/invariant property, the stage move after the first complete
delivery is acknowledged, and per-session plus global queries.

Usage: python3 scripts/check_backlog.py --binary ./bin/flushmeter
"""

import argparse
import json
import select
import socket
import subprocess
import tempfile
import time
from contextlib import contextmanager
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen


def check(ok, detail):
    if not ok:
        raise AssertionError(detail)


@contextmanager
def gateway(binary):
    with tempfile.TemporaryDirectory(prefix="flushmeter-backlog-") as tmp:
        config_path = Path(tmp) / "policy.json"
        # Long windows keep the aggregating stage stable; one-record batches
        # make every sealed frame a distinct stage-2 occupant.
        config = {
            "default": {
                "mode": "window", "window_ms": 10000, "max_age_ms": 10000,
                "batch_records": 64, "batch_bytes": 262144,
                "ack_ms": 10000, "max_retries": 0,
            },
            "rules": [
                {"prefix": "agg.", "profile": {
                    "mode": "window", "window_ms": 10000, "max_age_ms": 10000,
                    "batch_records": 64, "batch_bytes": 262144,
                    "ack_ms": 10000, "max_retries": 0}},
                {"prefix": "hold.", "profile": {
                    "mode": "window", "window_ms": 10000, "max_age_ms": 10000,
                    "batch_records": 1, "batch_bytes": 262144,
                    "ack_ms": 10000, "max_retries": 0}},
                {"prefix": "blk.", "profile": {
                    "mode": "window", "window_ms": 10000, "max_age_ms": 10000,
                    "batch_records": 1, "batch_bytes": 262144,
                    "ack_ms": 10000, "max_retries": 0}},
            ],
        }
        config_path.write_text(json.dumps(config))
        command = [
            str(Path(binary).resolve()), "-data", "127.0.0.1:0",
            "-control", "127.0.0.1:0", "-config", str(config_path),
            "-receipt-limit", "1",
        ]
        proc = subprocess.Popen(command, stdout=subprocess.PIPE, text=True)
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


def http(control, path, status=200):
    request = Request(f"http://{control}{path}", method="GET")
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
    return message


def ack(conn, reader, frame, outcome="accepted"):
    send(conn, "ack", batch=frame["batch"], last_seq=frame["last_seq"])
    reply = take(reader, "receipt")
    check(reply["outcome"] == outcome and reply["batch"] == frame["batch"], reply)
    return reply


def check_report(report, session, agg_records, send_records, recv_records, min_wait_ms):
    check(report["scope"] == "session", report)
    check(report["session"] == session, (report["session"], session))
    stages = report["stages"]
    for key, expected in (
        ("aggregating", agg_records),
        ("awaiting_send", send_records),
        ("awaiting_receipt", recv_records),
    ):
        stage = stages[key]
        check(stage["records"] == expected, (key, stage))
        check(isinstance(stage["oldest_wait_ms"], int), (key, stage))
        check(stage["oldest_wait_ms"] >= min_wait_ms, (key, stage["oldest_wait_ms"], min_wait_ms))
        check(stage["oldest_age_ms"] >= stage["oldest_wait_ms"], (key, stage))
        # Flat and vocabulary aliases expose the same stage measurement.
        check(report[key]["records"] == expected, ("flat " + key, report.get(key)))
    check(report["open"]["records"] == agg_records, report.get("open"))
    check(report["ready"]["records"] == send_records, report.get("ready"))
    check(report["sealed"]["records"] == send_records, report.get("sealed"))
    check(report["in_flight"]["records"] == recv_records, report.get("in_flight"))
    check(report["pending_receipt"]["records"] == recv_records, report.get("pending_receipt"))
    total = report["totals"]["records"]
    check(total == agg_records + send_records + recv_records, (report["totals"],))
    return stages


def run(startup):
    control = startup["control"]

    # A second, long-lived session proves global aggregation spans sessions.
    # It stays open until the global report has been checked.
    other = connect(startup)
    other_reader = other.makefile("rb")
    send(other, "hello", version=1, label="second")
    take(other_reader, "welcome")
    send(other, "pub", stream="agg.second", seq=1, payload="other")
    send(other, "ping", token="other-barrier")
    take(other_reader, "pong")

    with connect(startup) as conn, conn.makefile("rb") as reader:
        send(conn, "hello", version=1, label="backlog-check")
        welcome = take(reader, "welcome")
        session = welcome["session"]

        # Stage aggregating: two records in one open batch.
        send(conn, "pub", stream="agg.one", seq=1, payload="a1")
        send(conn, "pub", stream="agg.one", seq=2, payload="a2")
        send(conn, "ping", token="agg-barrier")
        take(reader, "pong")

        # Stage awaiting_receipt: one sealed one-record batch, fully sent.
        send(conn, "pub", stream="hold.one", seq=1, payload="h1")
        held = take(reader, "data")
        check(held["stream"] == "hold.one" and held["batch"] == 1, held)

        # Stage awaiting_send: two sealed batches blocked by the single
        # in-flight credit slot occupied by `held`.
        send(conn, "pub", stream="blk.one", seq=1, payload="b1")
        send(conn, "pub", stream="blk.one", seq=2, payload="b2")
        send(conn, "ping", token="blk-barrier")
        take(reader, "pong")

        time.sleep(0.4)

        report = http(control, f"/runtime/backlog?session={session}&detail=1")
        stages = check_report(report, session, 2, 2, 1, 250)
        check(stages["awaiting_send"]["batches"] == 2, stages["awaiting_send"])
        check(stages["awaiting_send"]["blocked_streams"] == 1, stages["awaiting_send"])
        check(stages["awaiting_send"]["oldest_batch"] == 2, stages["awaiting_send"])
        check(stages["awaiting_receipt"]["oldest_batch"] == 1, stages["awaiting_receipt"])
        check(stages["aggregating"]["oldest_stream"] == "agg.one", stages["aggregating"])
        streams = {row["stream"]: row for row in report["streams"]}
        check(streams["agg.one"]["aggregating_records"] == 2, streams)
        check(streams["blk.one"]["awaiting_send_records"] == 2, streams)
        check(streams["hold.one"]["awaiting_receipt_records"] == 1, streams)

        # The same report is embedded in the existing runtime session view.
        runtime = http(control, f"/runtime/session?id={session}&detail=1")
        check(runtime["backlog"]["totals"]["records"] == 5, runtime.get("backlog"))
        check(runtime["receipt"]["records"] == 1, runtime["receipt"])

        # Global report aggregates this session plus the short second session
        # (which holds one aggregating record).
        global_report = http(control, "/runtime/backlog")
        check(global_report["scope"] == "global", global_report)
        session_ids = {item["session"] for item in global_report["sessions"]}
        check(session in session_ids, session_ids)
        check(global_report["stages"]["aggregating"]["records"] >= 3, global_report["stages"])
        check(global_report["stages"]["awaiting_send"]["records"] == 2, global_report["stages"])
        check(global_report["stages"]["awaiting_receipt"]["records"] == 1, global_report["stages"])
        other.close()

        # Querying an unknown session and a bad id follow the API contract.
        http(control, "/runtime/backlog?session=999999", status=404)
        http(control, "/runtime/backlog?session=0", status=400)

        # First complete delivery acknowledged: held leaves receipt stats and
        # frees the credit, so sealed batch 2 is written and moves to the
        # receipt stage; batch 3 remains the sole awaiting-send occupant.
        ack(conn, reader, held)
        moved = take(reader, "data")
        check(moved["batch"] == 2 and moved["stream"] == "blk.one" and moved["first_seq"] == 1, moved)

        time.sleep(0.15)
        after = http(control, f"/runtime/backlog?session={session}")
        check_report(after, session, 2, 1, 1, 80)
        check(after["stages"]["awaiting_send"]["oldest_batch"] == 3, after["stages"]["awaiting_send"])
        check(after["stages"]["awaiting_receipt"]["oldest_batch"] == 2, after["stages"]["awaiting_receipt"])

        # Drain the remaining batches; send/receipt stages empty while the
        # explicitly never-flushed aggregation batch still holds two records.
        ack(conn, reader, moved)
        suffix = take(reader, "data")
        check(suffix["batch"] == 3 and suffix["last_seq"] == 2, suffix)
        ack(conn, reader, suffix)
        drained = http(control, f"/runtime/backlog?session={session}")
        check(drained["stages"]["awaiting_send"]["records"] == 0, drained["stages"])
        check(drained["stages"]["awaiting_receipt"]["records"] == 0, drained["stages"])
        check(drained["stages"]["aggregating"]["records"] == 2, drained["stages"])

        return {"session": session, "final": drained["totals"]}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", default="./bin/flushmeter")
    args = parser.parse_args()
    with gateway(args.binary) as startup:
        result = run(startup)
    print(json.dumps({"ok": True, **result}, sort_keys=True))


if __name__ == "__main__":
    main()

#!/usr/bin/env python3
"""End-to-end check for the online window-shortening strategy.

The same workload runs against the built gateway over the public TCP and
HTTP interfaces:

  * a sparse "low speed" stream whose records are spaced well apart, and
  * a load segment of 8 records every 24 ms for 22 rounds (176 records).

Mid-run the policy is shortened while an open batch still holds records.
The script verifies that the previously stuck head arrives promptly, that
post-switch receive latency drops by at least 30% against the baseline
window, and that initial data-plane socket write calls stay below half the
number of sent records.
"""

import argparse
from contextlib import contextmanager
import json
import select
import socket
import subprocess
import time
from pathlib import Path
from urllib.request import Request, urlopen


def check(ok, detail):
    if not ok:
        raise AssertionError(detail)


@contextmanager
def gateway(binary):
    command = [
        str(Path(binary).resolve()), "-data", "127.0.0.1:0",
        "-control", "127.0.0.1:0",
    ]
    with subprocess.Popen(command, stdout=subprocess.PIPE, text=True) as proc:
        try:
            ready, _, _ = select.select([proc.stdout], [], [], 6)
            check(ready, "startup notice was missing")
            startup = json.loads(proc.stdout.readline())
            yield startup
        finally:
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=6)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()
                    raise AssertionError("gateway did not stop")


def http(control, path, method="GET", value=None):
    body = None if value is None else json.dumps(value).encode()
    request = Request(
        f"http://{control}{path}", data=body, method=method,
        headers={"Content-Type": "application/json"},
    )
    with urlopen(request, timeout=4) as response:
        return json.load(response)


def send(conn, op, **fields):
    conn.sendall(json.dumps({"op": op, **fields}, separators=(",", ":")).encode() + b"\n")


def percentile(values, pct):
    ordered = sorted(values)
    index = min(len(ordered) - 1, round(pct / 100.0 * (len(ordered) - 1)))
    return ordered[index]


def run(binary):
    with gateway(binary) as startup:
        control = startup["control"]
        host, port = startup["data"].rsplit(":", 1)
        conn = socket.create_connection((host, int(port)), timeout=4)
        conn.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        with conn, conn.makefile("rb") as reader:
            send(conn, "hello", version=1, label="retune-bench")
            welcome = json.loads(reader.readline())
            check(welcome["type"] == "welcome", welcome)
            session = welcome["session"]

            initial = http(control, "/policy")
            gen = initial["generation"]
            config = initial["config"]
            long_window = config["default"]["window_ms"]
            check(long_window >= 200, config)

            short_config = json.loads(json.dumps(config))
            short_config["default"].update(mode="window", window_ms=40, max_age_ms=120)

            def put_policy(next_config, expected):
                reply = http(
                    control, "/policy", "PUT",
                    {"expected_generation": expected, "config": next_config},
                )
                return reply["generation"]

            def read_line(timeout=5):
                conn.settimeout(timeout)
                line = reader.readline()
                check(line, "connection ended while reading")
                return json.loads(line)

            def read_data(timeout=5):
                message = read_line(timeout)
                check(message["type"] == "data", message)
                return message

            def ack(frame):
                send(conn, "ack", batch=frame["batch"], last_seq=frame["last_seq"])
                reply = read_line()
                check(reply["type"] == "receipt" and reply["outcome"] == "accepted", reply)

            seq = {"quiet": 0, "bulk.load": 0}

            def next_seq(stream):
                seq[stream] += 1
                return seq[stream]

            # --- sparse low-speed sample under the long window ----------
            sparse_latency = []
            for _ in range(4):
                value = next_seq("quiet")
                started = time.monotonic_ns()
                send(conn, "pub", stream="quiet", seq=value, payload=f"q{value}")
                frame = read_data()
                sparse_latency.append((time.monotonic_ns() - started) / 1000.0)
                ack(frame)
                time.sleep(long_window / 1000.0 * 0.6)

            # Open a batch that is still pending when the policy shortens.
            head_seq = next_seq("quiet")
            send(conn, "pub", stream="quiet", seq=head_seq, payload="head")
            time.sleep(0.02)
            switch_started = time.monotonic_ns()
            gen = put_policy(short_config, gen)

            # The previously stuck head must be released by the new window.
            head = read_data(timeout=2)
            head_delay_ms = (time.monotonic_ns() - switch_started) / 1e6
            check(head_delay_ms <= 190, ("switch release too slow", head_delay_ms))
            check(head["records"][0]["payload"] == "head", head)
            ack(head)

            # --- load segment: 8 records / 24 ms for 22 rounds ----------
            post_latency = []
            load_records = 0
            for _ in range(22):
                round_start = time.monotonic_ns()
                for _ in range(8):
                    value = next_seq("bulk.load")
                    load_records += 1
                    send(conn, "pub", stream="bulk.load", seq=value, payload=f"b{value}")
                frame = read_data()
                post_latency.append((time.monotonic_ns() - round_start) / 1000.0)
                ack(frame)
                elapsed = (time.monotonic_ns() - round_start) / 1e9
                if elapsed < 0.024:
                    time.sleep(0.024 - elapsed)

            # Drain any trailing open batch.
            send(conn, "flush", stream="bulk.load")
            flushed = read_line()
            check(flushed["type"] == "flushed", flushed)
            if flushed.get("sealed_batches", 0):
                ack(read_data())

            stats = http(control, f"/stats?session={session}")
            data_calls = stats["io"]["data"]["calls"]
            sent_records = stats["totals"]["sent_records"]

            send(conn, "close")
            goodbye = read_line()
            check(goodbye["type"] in ("draining", "bye"), goodbye)
            while goodbye["type"] != "bye":
                goodbye = read_line()

    baseline_p99 = percentile(sparse_latency, 99)
    post_p99 = percentile(post_latency, 99)
    improvement = 1 - post_p99 / baseline_p99
    result = {
        "baseline_p99_us": round(baseline_p99, 1),
        "post_switch_p99_us": round(post_p99, 1),
        "p99_improvement_pct": round(100 * improvement, 1),
        "switch_release_ms": round(head_delay_ms, 2),
        "data_write_calls": data_calls,
        "sent_records": sent_records,
        "load_records": load_records,
        "write_call_ratio": round(data_calls / max(1, sent_records), 3),
    }
    check(improvement >= 0.30, result)
    check(data_calls < load_records / 2, result)
    return result


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", default="./bin/flushmeter")
    args = parser.parse_args()
    print(json.dumps(run(args.binary), sort_keys=True))


if __name__ == "__main__":
    main()

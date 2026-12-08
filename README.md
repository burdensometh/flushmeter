# FlushMeter

FlushMeter receives synthetic telemetry over a local full-duplex TCP connection. A producer sends records to named streams and the same connection receives batches and returns receipts. The local HTTP listener exposes live configuration and observations.

## Run on Linux

Go 1.24 or newer and Python 3 are enough to build and run the public checks.

```sh
GOTOOLCHAIN=local go test -count=1 ./...
mkdir -p bin
GOTOOLCHAIN=local go build -trimpath -o bin/flushmeter ./cmd/flushmeter
python3 scripts/smoke.py --binary ./bin/flushmeter
./bin/flushmeter -data 127.0.0.1:7230 -control 127.0.0.1:7231 -config fixtures/loopback-policy.json
```

Use port 0 to let the kernel choose a free port. Startup prints a single JSON line containing PID and bound addresses. Data and control listeners accept numeric loopback addresses. A local operator can act on a local session through the control listener. Use an isolated runtime when running independent exercises.

## Data protocol

Each UTF-8 JSON object ends in a newline. The first command is `{"op":"hello","version":1,"label":"sensor-1"}`. The `welcome` response identifies the session and PID.

| Command | Additional fields | Result |
| --- | --- | --- |
| `pub` | `stream`, `seq`, `payload` | Accepts a string record or returns an error. Each stream begins at sequence 1. Accepted records appear in asynchronous `data` messages. |
| `ack`, `nack` | `batch`, `last_seq` | Confirms the complete batch or requests another attempt. Responses distinguish accepted, duplicate, pending retry, unknown batch, and invalid position. |
| `flush` | Optional `stream` | Seals matching open batches. Acknowledgment credit still governs actual output. |
| `ping` | Optional `token` | Returns the same token with the session ID and observed policy generation. It follows commands read before it on this connection. |
| `status` | Optional `stream`, `batch`, `token` | Reads the current queue, the selected stream's progress, and the active or retained terminal state of a batch. |
| `close` | | Starts bounded graceful drain. Continue reading and acknowledging until `bye`. |

A `data` response contains batch ID, stream, first and last sequences, generation, attempt, sealing cause, and the ordered records. A retry retains batch ID, generation, and values. The next batch in the same stream waits for the current batch to reach a terminal state. Other streams may progress in between. A terminal `delivery` response reports exhausted attempts. A malformed line receives an error. Oversize and truncated lines end the session.

Each stream's `batch_bytes` profile value is a hard budget for the **actual outbound wire frame**, measured as the exact compact JSON `data` line including every envelope and record marker, all JSON escape expansion (quotes, backslashes, control characters, and HTML-sensitive runes), and the trailing newline. Records are greedily packed by that yardstick: when the next record would push the frame past the budget, the current prefix is sealed as its own batch and the record starts a new one. Split pieces keep contiguous sequences and advance in the stream's original order; each piece has its own batch ID and receipt, and retries of a piece reuse that batch ID and its exact records. If a single record's own frame already exceeds the active budget, `pub` is rejected with an `error` message carrying `code:"frame_limit"` and the unconsumed `expected_seq`; no sequence is advanced and no batch is created, so the caller can resubmit a compliant record with the same sequence and succeed. The protocol-wide `MaxFrameBytes` (2 MiB) remains the absolute encode ceiling.

## Configuration and observation

| HTTP route | Behavior |
| --- | --- |
| `GET /health` | PID, readiness, bound data listener, protocol version. |
| `GET /policy`, `GET /policy/resolve?stream=quiet` | Current policy and the effective rule for a stream. Longest prefix wins. |
| `PUT /policy` | Pass the current generation as `expected_generation` and a complete `config`. Stale attempts receive 409. An identical configuration keeps its generation. |
| `POST /policy/preview` | Accepts the update shape plus `streams` and resolves the resulting effective changes without applying them. |
| `GET /policy/history`, `GET /policy/revisions/{generation}` | Bounded revision history and retained configuration. |
| `POST /policy/restore` | Publishes a retained configuration using `expected_generation` and `source_generation`. |
| `GET /stats`, `GET /stats?session=1&stream=quiet&histogram=1` | Process or session counts, optional tracked stream, histogram buckets, and socket I/O. |
| `GET /sessions?active=1`, `GET /runtime/session?id=1&detail=1` | Recent sessions and active queue, pending receipts, deadlines, and socket options. |
| `GET /runtime/limits`, `GET /runtime/process` | Runtime resource limits and process-local Linux observation. |
| `POST /runtime/sessions/{id}/flush`, `POST /runtime/sessions/{id}/drain` | Seal queued batches or begin graceful drain through the local control listener. |
| `GET /events?after=0&limit=64`, `GET /events/follow?after=0&wait_ms=1000` | Bounded lifecycle journal with a cursor and explicit gap indicator. |
| `GET /events/batch?session=1&batch=2` | Retained send and receipt evidence for one batch. |
| `POST /windows`, `POST /windows/{id}/end` | Start and end a counter-difference window. Pass a `name` and optional `session` to start. Read an open window with `GET /windows/{id}?preview=1`. |

`window` waits for a quiet period, limited by the age of the oldest record. `deadline` uses the first accepted record's timestamp. Size and explicit flushes can seal earlier. Online updates are observed at command boundaries and new batches pick up the latest resolved rule. A receipt uses the rule captured with its batch.

Socket I/O counts each kernel call, including short writes, interrupted calls, and would-block returns. Read, control, initial data, and retry have separate counters. Process-wide Linux I/O also includes the control plane and runtime activity. Window percentiles are upper bounds from histogram differences. For precise end-to-end timing, a peer can record the time at which each full data frame is received.

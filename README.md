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
| `GET /sessions?active=1`, `GET /runtime/session?id=1&detail=1` | Recent sessions and active queue, pending receipts, deadlines, and socket options. The session view embeds the same `backlog` report described below. |
| `GET /runtime/backlog`, `GET /runtime/backlog?session=1&detail=1` | Same-instant three-stage backlog report with record/batch/byte counts and oldest wait per stage. With `session` (or `id`) it reports one session; without it, a process-wide aggregate with one entry per active session. The same handler answers `/runtime/queues`, `/runtime/queue`, `/runtime/stages`, `/runtime/report`, `/runtime/backlogs` and `/runtime/backlog-report`. |
| `GET /runtime/limits`, `GET /runtime/process` | Runtime resource limits and process-local Linux observation. |
| `POST /runtime/sessions/{id}/flush`, `POST /runtime/sessions/{id}/drain` | Seal queued batches or begin graceful drain through the local control listener. |
| `GET /events?after=0&limit=64`, `GET /events/follow?after=0&wait_ms=1000` | Bounded lifecycle journal with a cursor and explicit gap indicator. |
| `GET /events/batch?session=1&batch=2` | Retained send and receipt evidence for one batch. |
| `POST /windows`, `POST /windows/{id}/end` | Start and end a counter-difference window. Pass a `name` and optional `session` to start. Read an open window with `GET /windows/{id}?preview=1`. |

## Backlog report

The receive-latency histograms only cover records that reached a first write, so a connection can look healthy while records pile up in queues that never send. `GET /runtime/backlog` measures every non-terminal record at one consistent instant on the session's own goroutine and splits it into three mutually exclusive stages:

| Stage key | Meaning | Enters when | Leaves when |
| --- | --- | --- | --- |
| `aggregating` (`open`) | Records inside an unsealed aggregation batch | `pub` accepted into the open batch | The batch is sealed by size, deadline, explicit `flush`, or drain |
| `awaiting_send` (`ready`) | Sealed frames still in the ready queue, including frames blocked by send credit (in-flight batch slots, in-flight bytes, or the per-stream head-of-line batch) | A batch is sealed and pushed to the ready list | The frame is taken and its complete first data frame has been written |
| `awaiting_receipt` (`in_flight`) | Complete frames written once and waiting for `ack`/`nack` or a retry deadline | The first full `data` frame write completes | A receipt reaches a terminal state (confirmed, exhausted, write failure, disconnect) |

Each stage object reports `records`, `batches`, `bytes`, `oldest_wait_ms`/`oldest_wait_us` (age of the oldest occupant since it entered that stage), `oldest_age_ms`/`oldest_age_us` (age of its oldest record since first acceptance), and the oldest occupant's stream/batch/sequence timestamps. The `awaiting_send` stage additionally reports `blocked_streams` and `oldest_sendable`. The three stages are available under `stages`, as flat top-level keys (`aggregating`, `awaiting_send`, `awaiting_receipt`), and as the vocabulary aliases `open`, `ready`, and `in_flight`/`pending_ack`.

Records are counted exactly once while moving between stages: sealing moves counters from `open_*` to `ready_*` in one transition, taking a frame removes it from the ready counters, and the receipt ledger keeps an explicit active-record counter that is released only at termination. For every report `totals.records` equals the accumulator's open-plus-ready records plus the ledger's active records. Acknowledging the first complete delivery removes those records from pending-send accounting and, once credit frees, the next sealed frame moves into `awaiting_receipt`.

`GET /runtime/backlog?session=N` returns one session report; `?detail=1` adds a per-stream `streams` breakdown merging that stream's open, ready, and in-flight counts. Without `session`, the handler fans one bounded snapshot out to every active session and returns `scope:"global"` with summed `totals`/`stages` (global oldest waits are recomputed from the earliest stage timestamp across sessions) and an ordered `sessions` array. Unknown sessions return 404 and non-positive/non-numeric ids return 400. The same report is embedded in `GET /runtime/session` as `backlog` and in the TCP `status` response as `progress.backlog`.

Reporting cost is bounded by the active queues, not by total traffic: each snapshot scans at most the stream map (bounded by `-stream-limit`), the ready list (bounded by `-queue-records`, since every ready frame holds at least one record), and the active receipt map (bounded by `-receipt-limit`); count totals are maintained O(1). The end-to-end contract is exercised by `python3 scripts/check_backlog.py --binary ./bin/flushmeter`.

`window` waits for a quiet period, limited by the age of the oldest record. `deadline` uses the first accepted record's timestamp. Size and explicit flushes can seal earlier. Online updates are observed at command boundaries and new batches pick up the latest resolved rule. A receipt uses the rule captured with its batch.

Socket I/O counts each kernel call, including short writes, interrupted calls, and would-block returns. Read, control, initial data, and retry have separate counters. Process-wide Linux I/O also includes the control plane and runtime activity. Window percentiles are upper bounds from histogram differences. For precise end-to-end timing, a peer can record the time at which each full data frame is received.

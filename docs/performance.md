# Offline replay measurements

This benchmark asks how long it takes a group of terminals to converge after reconnecting together. It measures the complete SDK and service path, including client startup, replication, SQLite commits and final content checks. The timer starts after offline writes have been queued. The load generator checks every expected record and field on every terminal and fails on any conflict or mismatch.

## Local measurements

One sample per configuration on a shared Linux machine with a four-core CPU quota and 16 GiB memory limit. Node.js 24.22.3, PostgreSQL 16.16, Rust release builds, loopback networking, on-disk SQLite with FULL synchronization. The baseline used the previous SDK and service with the same harness. [Raw measurements](measurements.json) include offline insertion latency and client drain percentiles.

| Revision and mode | Clients × writes | Verified copies | Convergence | Writes/s | Main loop p99 | Node peak RSS |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 2d1dfd4 inline | 12 × 50 | 7,200 | 7.33 s | 82 | 94 ms | 80 MiB |
| a5ae160 inline | 12 × 50 | 7,200 | 0.90 s | 668 | 111 ms | 74 MiB |
| a5ae160 inline | 32 × 100 | 102,400 | 13.99 s | 229 | 465 ms | 190 MiB |
| a5ae160 workers | 32 × 100 | 102,400 | 23.51 s | 136 | 97 ms | 1,201 MiB |
| 5bfd79b inline | 12 × 50 | 7,200 | 1.58 s | 380 | 263 ms | 75 MiB |
| 5bfd79b inline | 32 × 100 | 102,400 | 13.93 s | 230 | 427 ms | 255 MiB |
| 5bfd79b workers | 32 × 100 | 102,400 | 19.83 s | 161 | 84 ms | 1,482 MiB |

Revision 5bfd79b adds version checks, ID reuse protection and validation at the worker and SQLite boundaries. In its 32-client runs all 102,400 copies matched. The difference between the two 12-client samples illustrates why one local run should not be used as a capacity estimate.

Writes/s counts unique submitted orders divided by convergence time. Each client receives every order. The 32-client run therefore applies 102,400 record copies for 3,200 writes. The shared host was also used for a package check during the a5ae160 worker run. Treat the results as indicative. The sample size does not establish sustained throughput or a service objective.

Worker mode reduces stalls on the application thread while adding one Node isolate per terminal, startup time and message passing. The harness uses inline clients to seed offline files in both modes. It starts workers only for replay. RSS covers the Node process and its workers. PostgreSQL and Rust run separately.

## Reproduce

Build with `npm ci && npm run build && cargo build --locked --release`. In a shell with DATABASE_URL set to a disposable database and port 8080 free, run the following once per sample.

```sh
export DRIFT_APP="load-$(openssl rand -hex 8)"
export DRIFT_TOKEN="$(openssl rand -hex 32)"
target/release/drift-server &
pid=$!
curl --retry 10 --retry-connrefused --fail http://127.0.0.1:8080/readyz
npm run load -- 32 100
kill "$pid"
```

Use `DRIFT_WORKERS=1 npm run load -- 32 100` for the worker case. Use a fresh app name to exclude prior replay history. The harness deletes its own local files after the run. The PostgreSQL test records remain.

Before sizing a deployment, repeat with separate machines, real order sizes, subscriptions, aged history, slow disks, constrained links, TLS and sustained traffic. Monitor queue growth and conflicts throughout a full service shift. Include server failover and backup restore exercises. This test covers a reconnect burst on one host.

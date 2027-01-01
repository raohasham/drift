# Performance and reliability

## One million records on the 0.4 beta

Two release-mode service processes handled 200 concurrent inline clients on one Linux host with four CPU cores and 16 GiB of memory. The test loaded one million distinct accepted records directly into PostgreSQL 16 and then used the SDK for bootstrap and shared writes. Each client selected its own 5,000-record collection and an initially empty shared collection. The test checked every ordinal once, checked that the neighboring collection was empty and compared all 200 shared writes on each of the 200 clients.

| Measurement | Result |
| --- | ---: |
| Seed time, excluded from bootstrap | 63.38 s |
| Initial sync and verification | 154.10 s |
| Shared writes, convergence and verification | 7.18 s |
| Verified shared copies | 40,000 |
| Peak Node RSS | 714 MiB |

This is a single development run during beta hardening. A four-client soak ran on the same host. The million rows were seeded using SQL. The exercise measures scoped reads and shared delivery. It does not establish a million-write ingestion rate, multi-host latency or a guaranteed capacity.

To reproduce, build the release service and SDK, set DATABASE_URL to a disposable UTF-8 database, and leave ports 8190 and 8191 free. The harness retains seeded database rows. Use a fresh application for each run.

```sh
export DRIFT_APP="load-$(openssl rand -hex 8)"
export DRIFT_TOKEN="$(openssl rand -hex 32)"
npm run scale -- seed 200 5000
npm run scale -- verify 200 5000
```

## Reconnecting 32 clients on v0.3

Each client queues 100 documents offline. The timer starts when all 3,200 writes are ready for replay and stops after verifying every expected row. The full-feed run sends all records to every client. In the grouped runs, four clients share each collection. Each client must see the other three clients' documents in its group and no records from the seven other collections. The load generator uses a broad development token with narrower client selections. Server-enforced grants are tested separately in the [integration suite](../tests/suite.mjs).

| Mode | Collections | Verified copies | Convergence | Writes/s | Main loop p99 | Node peak RSS |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Inline, full feed | 1 | 102,400 | 29.53 s | 108 | 1,298 ms | 283 MiB |
| Inline, selective | 8 | 12,800 | 5.56 s | 575 | 813 ms | 120 MiB |
| Workers, selective | 8 | 12,800 | 18.43 s | 174 | 59 ms | 1,260 MiB |

These measurements use one shared Linux host, a four-core quota, 16 GiB memory, Node.js 24.22.3, PostgreSQL 16.16, loopback networking and on-disk SQLite. Each row is one run. All inline clients compete for the same Node thread. The grouped runs do less replication work because clients need fewer documents. Only partition collections where this matches the application's access model. Worker mode includes startup for all 32 isolates.

Before the SDK reused validated remote documents on pages with an empty local queue, the full-feed run took 33.28 s. A separate run overlapping other tests took 50.51 s. The [raw results](local-benchmarks.json) include both. The variation and high event-loop delay warrant deployment-specific measurements before choosing a latency budget.

## Subscription costs

Run `npm run bench:subscriptions` after building the SDK. The harness seeds a real local SQLite file with queued documents. It updates a single document 25 times per mode, discards five warmups and measures the remaining 20 updates. One listener counts calls. The filtered query matches 5% of documents. It does not measure the initial query, index build or rendering a UI.

| Documents | Original snapshot median | v0.3 snapshot median | v0.3 change median | v0.3 filtered snapshot median |
| ---: | ---: | ---: | ---: | ---: |
| 100 | 4.877 ms | 2.526 ms | 0.579 ms | 1.659 ms |
| 1000 | 10.099 ms | 0.639 ms | 0.629 ms | 0.478 ms |
| 5000 | 46.346 ms | 0.799 ms | 0.638 ms | 0.504 ms |
| 10000 | 105.551 ms | 0.837 ms | 1.269 ms | 1.648 ms |

These are small samples from one shared Linux machine. Filesystem latency varied between samples. Incremental listeners avoid full-array copies, while snapshot listeners still pay for a shallow copy. [Raw results](local-benchmarks.json) include the no-listener runs and p95.

## Sustained reliability

Use the disposable service setup below and run `npm run soak -- 3600 6` for one hour with six clients. The harness rotates an offline client through the group, reopens its database, checks individual receipts and periodically compares all visible rows against an independent model. A rolling window of documents exercises inserts, conditional replacements and deletions. Historical receipts continue accumulating.

A short local run completed 226 disconnect and restart cycles in 186 seconds with six clients, 3,948 accepted writes and 16,200 verified row copies. Peak Node RSS was 132.46 MiB. An eight-client run on v0.3 completed 567 restarts in 300.48 seconds, with 13,448 accepted writes and 72,320 verified row copies. Peak Node RSS was 202.98 MiB. This run preceded the empty-queue optimization. A multi-hour deployment soak remains necessary for capacity planning.

## Historical replay comparison

The following runs predate the v0.3 receipt, scope and snapshot changes.

This benchmark asks how long it takes a group of clients to converge after reconnecting together. It measures the complete SDK and service path, including client startup, replication, SQLite commits and final content checks. The timer starts after offline writes have been queued. The load generator checks every expected record and field on every client and fails on any conflict or mismatch.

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

Worker mode reduces stalls on the application thread while adding one Node isolate per client, startup time and message passing. The harness uses inline clients to seed offline files in both modes. It starts workers only for replay. RSS covers the Node process and its workers. PostgreSQL and Rust run separately.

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

Use `npm run load -- 32 100 8` for eight groups and `DRIFT_WORKERS=1 npm run load -- 32 100 8` to run them in workers. The optional third argument must divide the client count and range from 1 to 128. Set DRIFT_LOAD_PORT to match a custom loopback port. Use a fresh app name to exclude prior replay history. The harness deletes its own local files after the run. The PostgreSQL test records remain.

Before sizing a deployment, repeat with separate machines, representative document sizes, subscriptions, aged history, slow disks, constrained links, TLS and sustained traffic. Monitor queue growth and conflicts throughout a full service shift. Include server failover and backup restore exercises. This test covers a reconnect burst on one host.

# Testing replication failures

A local commit, a server decision and a visible change on another device can happen at different times. The tests check all three where applicable. A final row count alone can hide a lost edit or an incorrect receipt.

## Failure reports and regression tests

These public reports describe failure modes in specific versions or configurations. They inspired the scenarios below. The tests exercise Drift's protocol. They make no claim about the current state of other products.

| Report | Scenario exercised in Drift | Required outcome |
| --- | --- | --- |
| [RxDB #10370](https://github.com/pubkey/rxdb/issues/10370) | Hold a committed response, edit the same document again and break the socket. | Both mutation IDs get accepted receipts in order. A fresh device reads the second value. |
| [RxDB #10337](https://github.com/pubkey/rxdb/issues/10337) | A second device commits a newer version before the first device receives its answer. | The first receipt remains valid. The next exchange leaves the newer version visible. |
| [Electric #4847](https://github.com/neondatabase/electric/issues/4847) | Interrupt a 140-document snapshot after page one. Update a seen record, delete an unseen one, insert another, then reopen the file. | Every visible row matches the source after catch-up. |
| [PouchDB #9307](https://github.com/apache/pouchdb/issues/9307) | Abort the SQLite checkpoint update after staging remote data and consuming a receipt. Also inject incomplete and inconsistent replies. | The interrupted transaction rolls back. The receipt stays pending, the cursor stays put and the page can be replayed. |
| [PowerSync JS #1249](https://github.com/powersync-ja/powersync-js/issues/1249) | Keep the WebSocket open while withholding responses after the first successful exchange. | A short confirmation wait times out. The SDK replaces the socket and resolves the original mutation without duplicating the row. |
| [PowerSync JS #1198](https://github.com/powersync-ja/powersync-js/issues/1198) | Reopen an identity-bound database offline under a different identity or with no identity. | Both attempts fail. The original account can open the file with its queue intact. |

[Network tests](../tests/failures.mjs) use a WebSocket proxy between the SDK and the real Rust service. [Storage tests](../tests/edge.mjs) inject SQLite transaction errors and malformed replies. The SQLite trigger simulates an aborted transaction. Hardware failure and filesystem corruption require separate recovery drills.

## Regressions reported against Drift

| Issue | Reproduction and expected behavior |
| --- | --- |
| [#1](https://github.com/raohasham/drift/issues/1) | Store an array or object alongside its serialized text. In both execution modes, equality queries and paginated reads must return only the requested string. |
| [#3](https://github.com/raohasham/drift/issues/3) | Add observers inside a callback after two nested writes. Their first view includes both writes and never rewinds. Unsubscribing during a page prevents further delivery. |
| [#4](https://github.com/raohasham/drift/issues/4) | Lose the acknowledgement for a string containing a NUL character, reopen offline, edit it and insert another record. Replay must reuse the first receipt, confirm both subsequent writes, preserve the full string on a fresh client and allow deletion. |

## Running the checks

The transport test generates temporary certificates with the OpenSSL CLI. It first connects to an untrusted endpoint, then reopens the same file through a trusted TLS proxy with a 100 ms response delay. It requires 65 distinct accepted receipts and compares a fresh replica to the original. The temporary trust configuration only applies to the test processes.

Run `npm ci` and `npm run check` in the checkout. Run `npm test` for the offline suite. With port 8080 free and DATABASE_URL set to a disposable PostgreSQL database, run `npm run test:integration`. It includes Rust tests, builds a release server, runs [service checks](../tests/suite.mjs) and runs the full Node suite with integration enabled. Database lock timeouts, socket resets and a killed server are deliberate. The test app uses a new name on each run and leaves its history in that disposable database.

[Concurrency tests](../tests/races.mjs) cover competing conditional edits, duplicate offline claims, dependent changes after a conflicting edit and updates racing a deletion. [SDK tests](../tests/features.mjs) cover membership changes, index semantics, pagination, rejection recovery and inspector access. Use the [performance guide](performance.md) for sustained disconnects, verification against an independent model and reconnect bursts.

## Two services and an older backup

Use the local development Compose project with an up-to-date image. Run these commands on a disposable development host.

```sh
npm run build
node scripts/dev.mjs
docker compose build server
docker compose up -d --wait db
npm run test:restore
```

The [restore drill](../scripts/restore.mjs) creates randomly named databases inside the Compose PostgreSQL service. It starts two independent Rust processes against the same primary. Two offline clients claim the same ID through different processes. Exactly one wins and both return the same owner.

The drill then writes 100 documents, deletes one, takes a custom-format pg_dump and commits another write. A third process uses a separate database populated with pg_restore. A fresh client must recover the 99 live documents and reject reuse of the deleted ID. A client with a newer checkpoint must stop with `history_mismatch` and retain its unsent write. Reopening against the original primary must confirm that write. The script stops its temporary services and drops its test databases on exit. The Compose database service stays running.

## Deployment decisions

- Use a separate file for each account and replication scope. Set `identity` from the first connection. An application that omits it has no local identity check.
- Decide which actions can proceed on a local commit and which require server acceptance. Use separate idempotency keys for side effects such as charging a card or sending a notification.
- Verify the planned workload over the actual network, with TLS, realistic data sizes, slow consumers and aged history. Measure tail latency and memory over a full operating cycle.
- Rehearse database failover and point-in-time recovery with the intended infrastructure. A checkpoint anchor can detect a missing or replaced event at that position. It cannot certify every earlier event or reconstruct missing server history.

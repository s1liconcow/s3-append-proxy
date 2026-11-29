# etcd gateway on s3-append and Raft

`append-etcd` implements etcd 3.7.4 over the s3-append object API. It links the upstream protocol handlers and state machine and implements their Raft stable-storage boundary. Each member publishes native Raft entries, term, vote, commit index and incoming snapshots to its own append journal. The existing append Raft tier commits those records on its SSD voters and archives them to S3. Clients connect directly to the gateway with ordinary etcd clients.

## Run a member

Build from the repository root with Go 1.26.11, curl, sha256sum, tar and GNU patch. The build verifies the pinned upstream source archive, compiles the gateway integration and runs its Go storage tests. The client tools and reference server for testing are available through `etcd/fetch`.

```sh
etcd/build
export PATH="$(etcd/fetch):$PATH"
```

Point the gateway at a **public append API listener** of your existing Raft cluster. The example uses the first public voter in the local three-voter setup. For a remote deployment use the HTTPS origin and set `APPEND_BEARER_TOKEN` for the append service. A load balancer can give the gateway a stable origin across public voter failures. [Raft setup and storage modes](../docs/local-tier.md#ha-with-independently-replicated-shards)

```sh
target/release/append-etcd --endpoint http://127.0.0.1:8787 --allow-http \
  --journal member-a --create
```

The default client listener is `127.0.0.1:2379`. In a second terminal with the client tools on your path, write and read a key.

```sh
etcdctl put /example/message hello
etcdctl get /example/message
etcdctl endpoint status --write-out=table
```

Stop the gateway with SIGTERM or Ctrl-C. Restart with the same journal name and omit `--create` to recover the same member. Creation is exclusive. Each process builds a fresh private working directory for etcd's bbolt backend and local WAL from the authoritative append records. `--cache-dir DIR` selects its parent. A killed process can leave a private directory there which can be removed after the process exits.

```sh
target/release/append-etcd --endpoint http://127.0.0.1:8787 --allow-http \
  --journal member-a
```

## Membership and configuration

Pass upstream etcd server flags or `--config-file` after `--`. Client and peer TLS, authentication, quotas and advertised URLs use the upstream configuration. The gateway chooses the working database and WAL paths on every startup. The append credential is independent of etcd client and peer credentials.

The storage voters replicate each member's journal. The etcd members use their own Raft protocol for etcd membership, leader transfer and client-visible consistency. To run a three-member etcd cluster, assign one journal per member and configure the same initial member list on all three. For example, on each host set `NAME` to its member name and `APPEND_ORIGIN` to the storage endpoint. The example assumes certificates for the corresponding DNS names.

```sh
PEERS='node1=https://node1:2380,node2=https://node2:2380,node3=https://node3:2380'
target/release/append-etcd --endpoint "$APPEND_ORIGIN" --journal "$NAME" --create -- \
  --name "$NAME" --initial-cluster "$PEERS" \
  --listen-peer-urls "https://$NAME:2380" --initial-advertise-peer-urls "https://$NAME:2380" \
  --listen-client-urls "https://$NAME:2379" --advertise-client-urls "https://$NAME:2379" \
  --peer-cert-file "$PEER_CERT" --peer-key-file "$PEER_KEY" \
  --peer-trusted-ca-file "$PEER_CA" --peer-client-cert-auth \
  --cert-file "$SERVER_CERT" --key-file "$SERVER_KEY" \
  --trusted-ca-file "$CLIENT_CA" --client-cert-auth
```

## Commit and recovery

The gateway intercepts each Raft `Ready` before application, peer messages or ReadIndex replies become visible. It writes one versioned record for the hard state, entries and snapshot references with an expected append offset. Commit-only updates are durable too. A retry reuses the original ID, bytes and offset and checks the returned receipt. The first durable batch includes the original cluster and member IDs.

An incoming snapshot uploads its bbolt image in 1 MiB immutable chunks. Large batches use the same chunk path. The conditional journal record publishes the complete payload after the chunks have committed. Replay checks chunk lengths and SHA-256. Records live under `etcd/v1/<journal>/pages/` and chunks under `etcd/v1/<journal>/blobs/`. Journal pages roll after 64 records. Each reopen claims the recovered tail. A displaced writer fails its next publication or quorum tail check before releasing a linearizable read. A storage failure the gateway cannot resolve stops the member.

In replicated SSD mode, a storage acknowledgment means a majority of the append voters committed the record. S3 archival is asynchronous. A fresh direct-mode proxy can recover the archived prefix after the tier has drained and its writers have stopped. Use the existing SSD replicas to recover recently acknowledged records still waiting for archival. Direct S3 mode acknowledges the conditional S3 manifest write. [Storage acknowledgment and recovery](../docs/local-tier.md)

Cold startup scans the journal history and materializes the latest received snapshot plus the member's Raft log. etcd compaction and defragmentation retain their usual client semantics. Historical append records and chunks consume object storage, including uploads interrupted before publication. Provision the append tier for 1 MiB chunks, at least 64 receipts per journal object, and the accumulated manifest and payload data.

## Compatibility and verification

The differential test starts stock etcd and a separately built gateway. It checks observed calls against the 3.7.4 client service definitions, including Lock and Election, which etcd registers after it initializes its gRPC metrics. Both servers must serve **52 of 52 methods** with matching streaming types.

| Service | Methods exercised |
| --- | ---: |
| KV | 6 |
| Watch | 1 |
| Lease | 5 |
| Cluster | 5 |
| Maintenance | 8 |
| Auth | 17 |
| Lock | 2 |
| Election | 5 |
| gRPC health | 3 |

The workload compares native RPCs and HTTP/JSON behavior for binary keys and values, transaction branches, historical reads, MVCC hashes, watch replay, leases, compaction errors, snapshots and auth. It verifies that a second lock holder waits for release and that an election observer receives a new proclamation from the same leader. It includes negative cases for premature learner promotion and transfer to a removed member. The percentage measures method coverage for this pinned release. The behavioral evidence covers the exercised request sequences.

The Linux CI integration uses a disposable RustFS bucket, three existing append-proxy voters and three gateway members. It exercises learner promotion, leader transfer, a killed member missing compaction, incoming snapshot installation and cold snapshot replay. A separate member commits a multi-chunk value with one storage voter offline. After a crash and archive drain, a fresh gateway and direct proxy recover cluster and member IDs, acknowledged data, revision, compaction and permissions from RustFS.

```sh
cargo build --release --locked -p append-proxy
etcd/build
export PATH="$(etcd/fetch):$PATH"
python3 -m venv .tools/etcd-tests
.tools/etcd-tests/bin/pip install grpcio-health-checking==1.85.4
.tools/etcd-tests/bin/python etcd/tests/integration.py
```

The bounded campaign drives the native gateway and append HTTP service through held, lost and refused receipts, member death and a competing writer claim. It checks acknowledgments, revisions, exact retry intent, cold recovery and read fencing, then replays each trace in a fresh process.

```sh
python3 scripts/install-verifier.py
.tools/bin/verify-local run verify.etcd.json --out .verify/etcd \
  --runs 8 --steps 6 --seconds 150 --timeout 12 --seed 17
```

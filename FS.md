# S3 Append Filesystem

**Design proposal, version 1.** A Linux process on one host can create a file, a process on a second host can append to it, and a reader on a third can keep using its open descriptor while the file is renamed. All three see the same volume through the native filesystem API, a FUSE mount, or a process-local `LD_PRELOAD` library. A volume may contain files much larger than one proxy append.

The design uses the repository's `s3-append-proxy` service. File bytes upload concurrently to independent append objects. A small, ordered metadata commit publishes the resulting file layout and directory changes. That commit determines which bytes readers can see. The [implementation contract and acceptance tests](SPEC.md) define the required behavior.

## Using one volume three ways

| Entry point | How an application uses it | Where it fits |
| --- | --- | --- |
| Native API | Open a volume with the Rust client or the versioned C ABI. Use handles, positional or vectored I/O, directory cursors and explicit durability barriers. | Services that need batched I/O, assigned append offsets or an explicit way to resolve an uncertain write. |
| FUSE | Mount the volume once. Applications open ordinary paths and get real kernel file descriptors. | Shells, pipelines, static binaries and programs that make Linux system calls directly, within the mount's supported operation set. |
| `LD_PRELOAD` | Launch an existing dynamically linked program with a managed path prefix. Its supported libc file operations go directly to a host agent. | Running a qualified application without installing a mount or changing its source. |

For example, these **proposed** commands expose the same volume UUID at two different paths. The endpoint and user identity are supplied by the client's local profile. The FUSE mountpoint exists and is empty. The preload prefix is reserved for the process. A deployment can use either interface independently.

```sh
s3afs mount --volume team --mountpoint /mnt/team
printf 'ready\n' > /mnt/team/status
env S3AFS_VOLUME=team S3AFS_ROOT=/team LD_PRELOAD=libs3afs_preload.so \
    /usr/bin/cat /team/status
# ready
```

A native client can open `/status` in volume `team` and read the same six bytes. File descriptors survive a rename. An open handle to an unlinked file continues to refer to the original inode even if another client immediately reuses the name.

## Components and trust

```mermaid
flowchart LR
    SDK["Rust or C caller"] --> A["Host agent"]
    VFS["Linux VFS"] --> F["FUSE daemon"]
    F --> A
    APP["Application and preload library"] --> A
    A --> M["Gateway metadata workers"]
    A --> D["Gateway data workers"]
    M --> P["s3-append-proxy"]
    D --> P
    P --> S["S3-compatible storage"]
```

The host agent owns the connection pool, immutable read cache, outstanding operation IDs and process open descriptions. It authenticates local peers and multiplexes work across them. A native deployment can embed the client side of this protocol. A FUSE daemon and a preload process on different machines need no shared memory to agree on a file.

Trusted filesystem gateways validate identity, directory search permissions, file access, volume membership, session state and quotas. Metadata workers can submit competing commits. Routing a volume's mutations to one preferred batcher usually saves a competing append and a round trip. Another worker can take over from the durable journal immediately. Correctness depends on the journal offset check, so even two workers that both believe they are primary cannot overwrite each other's state.

Data workers handle large buffers independently of that batcher. A read plan or upload ticket binds the authenticated principal, volume, permitted immutable byte ranges or upload IDs, expiry and maximum bytes. The data workers validate it. Only trusted services have the proxy bearer token or bucket credentials. Applications never receive authority to append to the journal or read an entire pack containing another file's data.

## What the storage layer supplies

| Existing primitive | Use in this design |
| --- | --- |
| Nonempty `POST /v1/objects/{key}` with `Idempotency-Key` and optional `Append-Offset` | Store an immutable object with expected offset zero, or append a metadata frame at the exact journal tail read by the proposer. |
| Receipt with request ID, offset, length, total length and generation | Recover the outcome of a specific storage attempt. A receipt has scope within one virtual object. |
| `HEAD` and single-range `GET` via `AppendClient::length` and `read_range` | Establish the current tail, read a bounded suffix and fetch data at known offsets. A returned range belongs to one committed proxy snapshot. |
| Direct S3 manifest compare-and-swap or replicated SSD majority commit | Supply the volume's declared durability boundary. A confirmed append to each referenced object precedes publication of its reference. |

Separate proxy processes serialize updates to one virtual object. The service verifies selected segments, and in direct mode may fetch a complete segment for a short range. Its default limits include 8 MiB per append, 4 MiB per encoded manifest and 4,096 entries per virtual object. Each append grows a vector manifest. These costs drive the pack sizes, journal batching and mandatory rotation below. Native S3 Express append is unnecessary for this protocol. [Proxy append semantics](https://github.com/s1liconcow/s3-append-proxy/blob/1ba669d3d29acbfc42ca1d2321749156dde35a68/docs/s3-semantics.md) · [Storage tier guarantees](https://github.com/s1liconcow/s3-append-proxy/blob/1ba669d3d29acbfc42ca1d2321749156dde35a68/docs/local-tier.md)

The Rust B+ tree client already demonstrates ordered keys, atomic edits in a single append, conflict detection and exact-intent retry. New handles to that store replay its history and its transaction frame is limited to 1 MiB. The filesystem reuses the transport and the ordered-index approach. It gives the filesystem its own log format, lazy checkpoint pages and namespace, so opening a large volume has bounded historical replay. These are new filesystem components. [Rust client and multi-client verification](https://github.com/s1liconcow/s3-append-proxy/blob/1ba669d3d29acbfc42ca1d2321749156dde35a68/crates/s3-proxy-client/README.md)

## Volume layout

A deployment maps a human volume name to a UUID and a gateway endpoint. Formatting is explicit. An unknown or unreachable volume cannot be formatted by opening it. Internal keys use the reserved virtual prefix `s3afs/v1/<volume-uuid>/`. User path components are byte strings stored in the directory index. Renaming a directory with a million children changes its parent entry and a few inode records, independent of the total bytes below it.

| Virtual key below the volume prefix | Contents and ownership |
| --- | --- |
| `super` | Immutable format descriptor, root inode, volume identity, durability class, capacity and protocol limits. |
| `epoch/<n>` | One metadata journal beginning with a checkpoint reference. Each group of filesystem operations occupies one append. A terminal seal names the next epoch and its checkpoint. |
| `pack/<id>` | Immutable file bytes. A data worker builds the pack, appends it once at offset zero, and records its receipt and byte-range descriptors. |
| `page/<digest>` | Immutable, checksummed checkpoint index pages. The checkpoint root reaches all required catalog state. Equal page bytes may share a page within a volume. |

The catalog indexes inode attributes, entries keyed by parent inode and name, and non-overlapping extents keyed by inode and logical start. It also covers sessions, open references, retry results, quotas and allocator state. A regular file can contain inline bytes, ranges in several packs and holes. Reading a hole returns zeros. Immutable pages support range lookups within a large directory or fragmented file without replaying its writes from creation. Opening a volume reads its superblock, locates its newest epoch, loads the checkpoint root, and replays that epoch's suffix.

The first release uses one metadata commit order per volume. Thus a cross-directory rename, a hard link and its link count, or an append and its new EOF fit in a single publication. Independent volumes can commit on different workers and proxy shards. Within one volume, payload traffic scales across objects and workers. Metadata throughput on a sufficiently hot volume reaches a ceiling at the group commit rate. Splitting that volume's namespace across independent logs would require a new cross-log transaction protocol.

## How reads and writes work

**Write and append.** The agent gives the logical operation a stable ID before sending it. Data workers stream large payloads into bounded packs and obtain durable receipts, in parallel where possible. Small writes can travel inline in the metadata frame. At the current journal tail the batcher checks the handle, permissions and quotas, then patches the current extent map. `O_APPEND` takes EOF at this step. It records the chosen starting offset, byte count, new size and operation result together. A group becomes visible when its expected-offset append commits. A reply means both the referenced bytes and the publication crossed the declared durability boundary.

**Random overwrites.** Replacing a middle interval splits any old extent on its boundaries, preserves both untouched sides, and installs the new interval. A write after EOF leaves an implicit hole. Shrinking a file clips the last extent and removes the suffix. Extending it later adds a hole. A large truncation fits in a small journal entry because a range edit can name every mapping to remove by its two bounds.

**Read.** The gateway establishes a fresh metadata revision after the call begins, checks the handle and returns a plan for exactly one file layout. The data workers coalesce adjacent ranges, fetch independent packs concurrently and verify complete integrity units before returning authorized slices. The agent checks each returned slice and assembles the bytes in logical order. A writer can truncate or replace those bytes while the read is in flight. Their immutable references remain valid for the read. A later call on the same handle takes a fresh revision. A directory cursor instead pins its enumeration revision until rewind or close.

**Namespace operations.** Path traversal checks search permission on every directory it enters. The authority resolves both parents of a rename in the same transaction, checks for cycles and an incompatible or nonempty destination, updates parent pointers and link counts, and publishes the whole change. An open-with-create installs the name and the open reference together. A last unlink removes the name immediately. Reclamation of the inode waits for its open and protocol references.

### A concurrent append with a lost reply

Suppose inode 41 contains `ABCD`. A FUSE request and a native client each append while a preload process still has the inode open.

| Event in commit order | Result |
| --- | --- |
| FUSE submits `xy` with operation A. Its reply is lost after commit. | Revision 18 records A at offset 4, length 2. The file is `ABCDxy`. |
| The native client appends `!` with operation B. | Revision 19 records B at offset 6. The file is `ABCDxy!`. |
| The agent resolves A after switching gateways. | It receives A's original offset 4 and length 2. EOF stays at 7. |
| Another client renames the file and overwrites offsets 1 and 2 with `rs`. | A fresh positional read on the preload handle returns `ArsDxy!`. |
| A client truncates to 2 and then extends to 5. | A fresh read returns the five bytes `41 72 00 00 00` in hex. |

The storage attempt ID identifies an exact frame, including its expected byte offset. The filesystem operation ID survives a new group, a changed tail and failover. Preserving both IDs lets a worker retry ambiguous storage I/O exactly and lets the caller recover its original filesystem result even after journal rotation.

## Visibility, failure and recovery

The default profile uses write-through publication. Successful writes are visible to a later read on another client without waiting for close, reopen or a cache timer. A read validates its metadata revision even on a cache hit. Only immutable, verified bytes can be reused across revisions. A FUSE syscall can be divided into several kernel requests. Each such request has its own publication or read snapshot. The precise atomicity boundary for each entry point is in [SPEC.md](SPEC.md#linux-fuse-interface).

| Event | Observable behavior and recovery |
| --- | --- |
| Worker dies after publishing a pack, before the metadata commit | Readers see the prior layout. A retry can use the confirmed pack. Unreferenced bytes consume space. |
| Timeout after sending a metadata frame | Resend the same bytes, offset and storage ID, or find the logical operation's receipt at a fresh revision. No second append is assigned to that operation. |
| Competing proposals at the same tail | One frame wins. The other worker refreshes, checks receipts, rechecks preconditions and evaluates surviving operations on the new state. |
| Network partition, S3 outage in direct mode, or loss of a shard majority in replicated mode | Reads needing an unavailable freshness check or data range can fail. New mutations cannot return success below the volume's durability boundary. A client can resolve an uncertain result after connectivity returns. |
| Session expires while a client is isolated | A committed fence invalidates its handles and prevents old requests from publishing. Reconnect creates a new session. Previously returned success remains durable. |
| Corrupt or truncated frame, checkpoint page or data unit | Reject the affected read or stop journal replay at the first invalid committed frame. Preserve evidence and use a verified copy for repair. Never serve fabricated zeros. |

**Durability choices.** A direct-S3 volume acknowledges the data-object commits and journal manifest commit on its backend. A replicated-SSD volume can acknowledge once each relevant shard has a durable majority. With three voters per shard in independent failure domains it tolerates one lost voter per shard. Archive draining is asynchronous and can progress at different rates for data and metadata. `fsync` on this volume promises the declared quorum boundary. An archive-only disaster restore needs a separately verified, complete recovery point. Memory mode is useful for functional tests. A single staging SSD has a single-device failure boundary. [Proxy replication and archive behavior](https://github.com/s1liconcow/s3-append-proxy/blob/1ba669d3d29acbfc42ca1d2321749156dde35a68/docs/local-tier.md)

**Bounded recovery.** An epoch must reserve room for a seal in both manifest entries and encoded manifest bytes. Near that bound, workers finish a checkpoint for an exact tail, persist its reachable pages and race to seal at that tail. The winner identifies the only legal successor. Any worker can finish initializing it after a crash. Epoch numbers are contiguous and their keys permanent, which permits exponential probing followed by binary search on cold start. The open epoch after its checkpoint has a configured maximum number of frames and bytes to replay.

**Space recovery.** Logical deletion, compaction of live index pages and physical deletion have different lifetimes. The current proxy has no virtual delete. Version 1 retains old packs, pages, closed epochs and storage orphans. Operators monitor physical growth separately from live logical bytes. Physical reclamation uses a quiesced copy of the live volume to a fresh exclusive prefix, verification and a fenced cutover. Online reclamation requires storage deletion plus protection for active readers, pending operations and retained recovery points. [Proxy capacity and orphan handling](https://github.com/s1liconcow/s3-append-proxy/blob/1ba669d3d29acbfc42ca1d2321749156dde35a68/docs/s3-semantics.md)

## Linux behavior applications depend on

The FUSE daemon uses low-level inode operations, direct I/O and zero name and attribute timeouts. It keeps kernel lookup counts and open counts separately. This prevents a long-lived kernel data page or a negative name cache entry from hiding another host's commit. Immutable range caching and read-ahead move to the agent. Kernel writeback would acknowledge dirty pages before the volume commit. Shared writable mappings would also need page invalidation and write coordination across hosts. The v1 Linux profile excludes coherent shared mappings. [Linux FUSE I/O modes](https://docs.kernel.org/filesystems/fuse/fuse-io.html) · [libfuse low-level operations](https://libfuse.github.io/doxygen/structfuse__lowlevel__ops.html)

The preload library intercepts the public libc calls used by its qualified applications, including stdio and directory entry points. A real local descriptor identifies a broker-held open description. Duplicates and forked children share offsets and file status flags. Descriptor flags such as close-on-exec stay per descriptor. Calls on ordinary host files go to libc. A managed-path error must reach the caller even if a local file has the same name. The library is opt-in per process. Static executables, secure-execution programs and code issuing direct syscalls use the FUSE path for supported operations. [Linux dynamic linker](https://man7.org/linux/man-pages/man8/ld.so.8.html) · [Linux open file descriptions](https://man7.org/linux/man-pages/man2/open.2.html)

## Performance engineering

| Workload | Fast path | Bottleneck to measure |
| --- | --- | --- |
| Many clients streaming different files | Write immutable packs concurrently. Pipeline staging for the next write with publication of the previous one. Readers prefetch contiguous ranges under a byte budget. | Network and proxy concurrency, fetched bytes per delivered byte, staging bandwidth and archive backlog. |
| Many small writes, including a hot append file | Inline small bytes, evaluate several calls in order, publish and acknowledge the group with one journal append. | Queue wait, group fill, manifest processing, CAS conflicts and p99 publish latency. |
| Large directories and cached random reads | Seek by ordered key, pin a directory cursor and cache verified index pages or payload units across readers. | Freshness round trips, page misses, full-segment amplification, extent fragmentation and negative lookup rate. |
| Overload or a slow backend | Admit by bytes and operation count. Limit in-flight range fetches, shed work before admission and budget retries with jitter. Give barriers and control frames scheduling capacity. | Queue depth, rejected requests, time to resolve uncertain writes, process RSS and fairness between clients. |

An uncontended direct-mode append usually costs a manifest GET, a segment PUT and a conditional manifest PUT. A group of 64 inline writes spends those three requests once for publication. An external pack costs another such append. Cold range reads and freshness checks add requests, and rotation adds checkpoint traffic. The benchmark counts those separately. `SPEC.md` sets the workload sizes, reference hardware, p99 and throughput targets and pass conditions. The targets are proposed release gates. Existing S3 gateway or append benchmarks measure different operations. [Upstream operation costs](https://github.com/s1liconcow/s3-append-proxy/blob/1ba669d3d29acbfc42ca1d2321749156dde35a68/docs/s3-semantics.md)

## Delivery sequence

1. Implement the format, replay and native handle operations against the direct append backend. Prove recovery after a lost receipt, a conflicting append and each rotation boundary.
2. Add group commit, bounded parallel I/O, lazy checkpoints and fencing. Race independent gateways and hosts against the same volume with an external history checker.
3. Add the low-level FUSE daemon and mountless glibc library. Run the same namespace and byte-content scenarios through all three entry points, including descriptor inheritance and unmodified executables.
4. Qualify direct-S3 and replicated-SSD durability separately. Publish compatibility, recovery and performance results with the backend configuration, toolchain, kernel, workload and raw distributions. The release criteria and required failure cases are in [SPEC.md](SPEC.md#acceptance-tests).

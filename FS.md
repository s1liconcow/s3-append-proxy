# S3 Append Filesystem v1 specification

A volume exposes one filesystem to concurrent clients through a native Rust or C API, a Linux FUSE mount, and a mountless `LD_PRELOAD` library for unmodified applications. File data can upload in parallel. A conditional append to the volume's metadata journal publishes the file layout and namespace changes together.

**Status.** Acceptance contract. `s3afs` implements most of it and [lists where it differs](docs/filesystem.md#how-it-works). The reference platform is 64-bit Linux, libfuse 3 for the mount, and dynamically linked glibc for the preload library. The storage contract uses the virtual append service in `s1liconcow/s3-append-proxy` at revision `1ba669d`. [Storage baseline](https://github.com/s1liconcow/s3-append-proxy/tree/1ba669d3d29acbfc42ca1d2321749156dde35a68)

“Must” is a conformance requirement. “May” permits an implementation choice. Performance numbers are proposed release targets. A volume advertises its format version, durability class, limits and supported optional features before opening a session.

[Architecture](#architecture-and-access) · [Storage format](#persistent-representation) · [Commit and recovery](#concurrency-retries-and-durability) · [Native API](#filesystem-api) · [FUSE](#linux-fuse-interface) · [Preload](#linux-ld_preload-interface) · [Performance gates](#performance-qualification) · [Acceptance tests](#acceptance-tests)

## Observable contract

| ID | Required observation |
| --- | --- |
| FS-01 | One volume has one committed ordering of metadata mutations. A successful namespace operation, or an accepted write unit, takes effect exactly once between invocation and success. Each read plan and single metadata lookup reflects a committed revision sampled after invocation. |
| FS-02 | Successful writes publish their data, size and timestamps together. Later opens, reads on existing handles and attribute queries from any client observe the change or a later one. A directory enumeration explicitly pins an older revision. |
| FS-03 | Appending N bytes chooses an interval of N consecutive bytes at current EOF in commit order. Two successful concurrent append units never overlap. A duplicate logical request returns the original interval. |
| FS-04 | Same-volume rename is atomic across both parents and any replaced inode. Open handles identify inodes independent of paths. Hard links share content, metadata and advisory locks. |
| FS-05 | A success reply requires durability of every newly referenced object and the publishing metadata frame in the volume's advertised class. After a recoverable crash, every acknowledged change is present unless superseded by a later committed change. |
| FS-06 | A fence, permission failure, missing or damaged committed byte range, or unresolved commit must surface through the API. A client must never substitute a local file, stale success, or zeros for that failure. |

The atomic I/O unit is one accepted native operation, one accepted intercepted libc request, or one FUSE protocol request. Larger calls can return a committed short count. The Linux kernel can also split a syscall across requests. Multi-call sequences and a VFS path walk can span revisions. File size is limited to `INT64_MAX` bytes. The reference volume accepts up to 8 MiB of file I/O per unit, independently of the smaller journal frame limit.

## Architecture and access

```mermaid
flowchart LR
    SDK["Native Rust or C API"] --> A["Host agent"]
    VFS["Linux VFS"] --> F["FUSE daemon"]
    F --> A
    APP["Application with preload library"] --> A
    A --> M["Gateway metadata workers"]
    A --> D["Gateway data workers"]
    M --> P["s3-append-proxy"]
    D --> P
    P --> S["S3-compatible storage"]
```

The host agent authenticates local peers, maintains open descriptions and pools connections. Trusted gateways authorize namespace changes and data access. Data workers can fetch or stage independent objects concurrently. Metadata workers may route a volume's mutations to one batcher to reduce contention. All workers must publish against the observed journal offset, including the worker taking over after a failure.

One metadata order per volume lets a rename update both directories in a single commit. The entries identify children by inode, so renaming a directory does not rewrite its descendants. For a volume with many writers, the number of operations per journal commit and the time to confirm that commit bound metadata throughput. Separate volumes can commit independently.

### Cross-interface example

Assume the client profile names a volume `team`, the FUSE mountpoint `/mnt/team` is empty, and the process reserves the prefix `/team` for the preload library. In the proposed interface, the following sequence must print `ready` followed by a newline.

```sh
s3afs mount --volume team --mountpoint /mnt/team
printf 'ready\n' > /mnt/team/status
env S3AFS_VOLUME=team S3AFS_ROOT=/team LD_PRELOAD=libs3afs_preload.so \
    /usr/bin/cat /team/status
```

The native API must return the same six bytes when it opens `/status` on `team`. FUSE resolves the first path in the kernel. The preload library resolves the second path through the agent and can run on a different host without a mount.

## Backend contract and volume admission

1. The filesystem must use virtual append objects through the proxy. In Rust, the existing transport offers `append(key, request_id, bytes, Some(offset))`, `length(key)` and `read_range(key, start..end)`. A missing object is distinguishable from a transport failure. Skip empty reads and writes before issuing storage I/O. [AppendClient](https://github.com/s1liconcow/s3-append-proxy/blob/1ba669d3d29acbfc42ca1d2321749156dde35a68/crates/s3-proxy-client/src/append.rs)
2. The backend must provide fresh manifest reads and atomic per-key conditional publication. A new append normally returns HTTP 201 and a replay returns 200 with the original receipt. Check the request ID, offset, length, generation and total length. The proxy checks matching receipts ahead of offset and capacity checks. A 409 may indicate changed tail or mismatched intent. A timeout, lost response or 503 can follow publication. [Append protocol](https://github.com/s1liconcow/s3-append-proxy/blob/1ba669d3d29acbfc42ca1d2321749156dde35a68/docs/s3-semantics.md)
3. Provision one exclusive backend prefix per direct deployment or replicated cluster. All gateways for a volume use the same proxy deployment, durability class and limits. Disable external mutation and lifecycle expiry on its live objects. Use separate prefixes for the native S3 gateway, other clusters and raw clients. Formatting binds the volume UUID to the configured deployment identity.
4. Support `direct-s3` as the reference class. The `replicated-ssd` profile requires durable majorities on the data, checkpoint and journal shards that participate in a commit. Memory and standalone SSD may be exposed as explicitly named development classes. Mounting a production volume against a weaker class must fail. The backing service's public API does not negotiate these deployment settings. Provision and verify them in the trusted gateway configuration. [Local tier](https://github.com/s1liconcow/s3-append-proxy/blob/1ba669d3d29acbfc42ca1d2321749156dde35a68/docs/local-tier.md)
5. Check configured payload, entry, manifest-byte and staging limits at format and gateway start. Leave room for the largest permitted control append. A deployment with insufficient headroom refuses writable admission. Use the production manifest serializer or a conservative proven upper bound that covers maximum IDs, numeric fields and packed segment paths. Requalify if the upstream format or limits change.

The proxy defaults are 8 MiB per append, 4 MiB per encoded manifest and 4,096 entries per virtual object. The manifest grows with every append, so a long-lived volume must rotate its journal. The existing Rust B+ tree client demonstrates snapshot reads, ordered keys and atomic edits in one append. The filesystem uses its own checkpointed catalog so a new client can open a volume without replaying its entire history. [Proxy limits](https://github.com/s1liconcow/s3-append-proxy/blob/1ba669d3d29acbfc42ca1d2321749156dde35a68/docs/s3-semantics.md) · [Rust client](https://github.com/s1liconcow/s3-append-proxy/blob/1ba669d3d29acbfc42ca1d2321749156dde35a68/crates/s3-proxy-client/README.md)

## Persistent representation

### Identity and encoding

All keys below are relative to `s3afs/v1/<uuid>/`, where `<uuid>` is lowercase hyphenated ASCII. Epoch numbers are 16 lowercase hexadecimal digits, pack IDs are 128-bit random identifiers written in lowercase hex, and page addresses are lowercase SHA-256 hex. Inode 1 is the root. A monotonically increasing 64-bit allocator never reuses an inode number in a volume. A format or restore that changes identity gets a new volume UUID. Identifiers and path bytes in metadata use binary strings.

| Object | Encoding and invariant |
| --- | --- |
| `super` | One FORMAT frame at offset 0. Fields include major/minor version, UUID, root inode, deployment ID, durability class, mandatory and optional feature bits, quotas and format limits. The first epoch is 0. |
| `epoch/<n>` | BEGIN, zero or more BATCH frames, and at most one terminal SEAL. One frame occupies one proxy append. All metadata appends require the observed byte offset. |
| `page/<digest>` | One immutable PAGE frame at offset 0. The address hashes the entire encoded frame. A page is either a sorted leaf of key/value pairs or an ordered list of child lower bounds and hashes. An empty tree has one empty leaf. |
| `pack/<id>` | One nonempty append of raw file bytes at offset 0. A pack is sealed by that single append. The storage receipt, lengths and integrity-unit hashes identify file ranges within it. A conflicting allocation must never overwrite an object. |

Metadata frames have a 16-byte header. Bytes 0–7 are `53 33 41 46 53 56 31 00`. Byte 8 is the kind (FORMAT 1, BEGIN 2, BATCH 3, SEAL 4, PAGE 5). Byte 9 is zero flags. Bytes 10–11 are the big-endian header length 16. Bytes 12–15 are the big-endian payload length. The payload uses RFC 8949 core deterministic CBOR. A 32-byte SHA-256 of header and payload follows, then a 4-byte big-endian total frame length. The total is `52 + payload_length` and cannot exceed 1 MiB. Encoders use definite lengths, unsigned integers for IDs and counters, signed integers for timestamps, and no floats or duplicate map keys. [CBOR deterministic encoding](https://www.rfc-editor.org/rfc/rfc8949.html#section-4.2.1)

Decoders must check lengths and arithmetic before allocation, validate ordering, verify checksums and reject unknown mandatory features. An unsupported major version or required feature fails the mount. A minor version may add ignorable descriptive fields. Changes affecting interpretation or visibility need a required feature bit. Damaged committed frames produce an integrity failure. Replay must never silently discard an invalid tail that storage reported committed.

### Catalog and extents

The checkpoint tree orders byte keys lexicographically. Prefix each key with a one-byte table ID. Encode numeric key components as fixed-width big-endian u64. Directory names consume the rest of the key. Define the following logical records in format major 1.

| ID and key components | Value |
| --- | --- |
| 1 · inode | Type, mode, uid, gid, link count, size, atime/mtime/ctime in Unix nanoseconds, inode version, directory parent or symlink bytes. The root's parent is root. |
| 2 · parent inode, name bytes | Child inode and type. Names are case-sensitive sequences of 1–255 bytes excluding NUL and slash. Dot and dot-dot are synthetic. |
| 3 · inode, logical start | Positive length and either inline bytes or a pack reference. A pack reference includes pack ID, unit offset and length, unit SHA-256 and slice start within the unit. |
| 4 · session number | Generation, authenticated owner, open/fenced state, expiration eligibility, acknowledged sequence watermark and outstanding window. |
| 5 · session number, handle number | Inode, opened rights, type and open-reference state. A directory cursor also pins its checkpoint root, epoch, frame offset and item revision so it can reconstruct exactly the enumerated state. |
| 6 · session number, sequence | Canonical intent digest, result or terminal error, assigned offset/count if applicable, and committing revision. |
| 7 · inode, lock ID | Lock class, owner, byte interval where applicable, and shared/exclusive mode. |
| 8 · control key | Allocator watermarks, live logical bytes, inode count, root configuration, volume read-only fence and session allocation state. |

Extents are disjoint half-open logical intervals wholly within file size. Missing intervals read as zeros. Each stored data integrity unit is at most 64 KiB and belongs to one file write. Multiple units may occupy one pack. A split extent can point into the same verified unit. Authorization limits the bytes returned to the caller even when a worker fetches a whole unit or pack. Verify the complete unit at the trusted worker, then return the exact authorized slice with its digest over the authenticated channel. An agent caching a whole unit must have authority for the complete unit and must reauthorize each use against the new read plan.

Writes splice into the latest map, preserve uncovered intervals and set size to `max(old_size, end)`. Truncate clips a crossing extent and deletes the entire higher logical key range. Growing creates holes. Update accounting, mode changes required on write, and timestamps in the same transaction. Adjacent compatible extents may merge. Any background repack must check the source inode version at publication and preserve each byte and outstanding read plan.

### Journal, checkpoints and rotation

| Frame | Required payload and interpretation |
| --- | --- |
| BEGIN | `{volume, epoch, prior_seal_hash, base_rev, root_hash}`. Epoch 0 uses a null predecessor and a deterministic initial root with inode 1. Later epochs reproduce the predecessor seal's exact values. |
| BATCH | `{volume, epoch, base_rev, items}`. Each ordered item carries `{rev, op, intent_hash, result, edits}`. Edits put or delete a catalog key or delete a half-open key range. Edits apply sequentially. Revisions advance by one per item. A large range deletion can be represented by its bounds. |
| SEAL | `{volume, epoch, tail_before_seal, last_rev, root_hash, next_epoch}`. The checkpoint root describes state after every BATCH ending at that byte and includes session, receipt, pin, lock, quota and allocator state. `next_epoch = epoch + 1`. |

For each operation the logical receipt is inserted as part of applying its item, so a result and its effects cannot be separated. Session creation, fencing, acknowledgment and allocation are themselves ordered operations. On replay validate base revision, contiguous item revisions, epoch, volume and transition legality. Readers can observe the final state of a batch. Operations in the same batch have the declared item order.

Format writes and verifies the initial checkpoint pages, then creates `super` and the first BEGIN at offset zero with exact-intent retries. The initial root and any format-time attributes must be reproducible from the immutable FORMAT descriptor. Multiple formatters for the same descriptor converge. A different descriptor for the same key is a format conflict. A mount may finish a missing genesis BEGIN after validating `super` and the checkpoint. It must never create an absent superblock.

1. Project the journal usage **including a future SEAL** before each BATCH. The reference profile permits at most 512 BATCH frames and 32 MiB of BATCH bytes per epoch, subject to the smaller upstream capacity. BEGIN and SEAL consume extra reserved entries and bytes. At the rotation boundary all proposers must stop admitting BATCH frames to that epoch.
2. Build the checkpoint at a known tail, reusing unchanged pages. Flush changed pages and their parents through offset-zero appends, confirm receipts and verify the root. Append SEAL at the same known tail. If a batch won at that tail, recompute the affected checkpoint path against the new state. If another seal won, adopt it.
3. After confirming the seal, create the deterministic successor BEGIN at offset zero. Its storage ID and bytes must be reproducible from the seal. Helpers may finish this step. It is illegal to create a successor speculatively, append after a seal or skip an epoch. A stale worker's old expected offset loses against the seal.
4. At cold mount, find the greatest existing contiguous epoch by exponential search and binary search using fresh HEADs. Validate BEGIN against the preceding terminal SEAL (locate that frame using its trailing length), and verify the checkpoint root. Replay only the current epoch, following any seal that races with mount. For a sealed tail with no successor, serve the sealed revision after checking for the successor or help create BEGIN. Only a confirmed missing key counts as absence.
5. A warm gateway gets a fresh tail with HEAD, applies the committed suffix to that byte boundary and follows seals. An immutable checkpoint or old epoch alone cannot establish freshness. A gateway may share a freshness probe among reads already waiting when the probe starts.

## Concurrency, retries and durability

### Reading a committed layout

After the read begins, the gateway must validate the handle and select one fresh committed revision for both file size and extent lookup. Data workers may coalesce neighboring ranges and fetch independent packs in parallel. The agent must check the verified slices against its read plan and deliver them in logical byte order. A concurrent truncate or unlink cannot change an already pinned plan. A later read on the same handle must select a fresh revision, including on a data-cache hit.

### Publishing an operation

The client assigns `OpId = (volume, session_number, generation, sequence)` and a digest of the canonical caller intent before the first send. The digest covers operation and flags, inode/handle or path and directory base, requested offset mode, byte count and the hash of the original data. Assigned EOF, batching, transient tickets and timestamps generated by the gateway are outside caller intent. The agent journals unresolved mutating intents locally when promising restart recovery and retains the bytes or a durable staging reference needed for exact retry.

```text
authorize staging, bound its bytes, and confirm immutable data receipts
loop:
    read a fresh journal tail and follow any seal
    recover original outcomes for duplicate operation IDs
    check live session generation, rights, namespace and quota
    apply each new intent in order against a private copy of that state
    encode resulting edits, results and assigned offsets in one BATCH
    append the BATCH with the observed epoch key and byte offset
    on confirmed receipt: reply with each operation's recorded result
    on unknown outcome: resolve that exact storage attempt
    on proven competing commit: refresh and re-evaluate outstanding intents
```

Storage attempts use a visible-ASCII idempotency key, for example 64 lowercase hex digits from SHA-256 over a deterministic length-delimited tuple of virtual key, expected offset and frame/body digest. For an uncertain attempt, keep object key, ID, expected offset and bytes identical. After a competing commit is established, first look up each logical receipt. A genuinely different proposal gets a new storage attempt ID. Use the same logical OpId throughout. An intent digest mismatch for an existing OpId is a protocol error. A storage ID conflict inconsistent with the derived tuple is an integrity error. Blind appends to the journal are forbidden.

The linearization point in direct mode is the proxy manifest CAS for the BATCH. In replicated mode it is durable majority commit of that journal append, after durable confirmation of the dependencies on their own shards. Until that point a staged pack is private to the operation. A barrier resolves previous relevant writes on the description, then samples a fresh authoritative revision. It covers every change to the target inode completed before the barrier began. `fdatasync` includes data and metadata needed to retrieve it. `fsync` includes inode metadata. `fsyncdir` covers committed directory entries. `O_SYNC` and `O_DSYNC` meet the corresponding barrier. A caller needing a durable name after a temp-file replacement may use file fsync, rename and parent directory fsync.

### Example of a lost append reply

Inode 41 initially contains `ABCD`. A preload client holds a readable handle to it throughout this history.

| Event in commit order | Required observation |
| --- | --- |
| A FUSE request appends `xy` as operation A. Its reply is lost after commit. | Revision 18 records A at offset 4, length 2. The file contains `ABCDxy`. |
| A native client appends `!` as operation B. | Revision 19 assigns offset 6. The file contains `ABCDxy!`. |
| The FUSE agent resolves A through another gateway. | It gets A's original offset 4 and length 2. File size stays at 7. |
| A client renames the file, then overwrites offsets 1 and 2 with `rs`. | A new positional read on the preload handle returns `ArsDxy!`. |
| A client truncates the file to 2 bytes, then grows it to 5. | A fresh read returns `41 72 00 00 00` in hex. |

### Session, receipt and handle lifetime

Allocate session numbers monotonically, authenticate their owner and never reuse an expired generation. Retransmitting session creation with the same authenticated creation nonce must return the original allocation. A session has a bounded window of outstanding sequence numbers (reference 1,024). Acknowledgment advances only a contiguous prefix of resolved operations. The service may discard detailed outcomes below that watermark, but must reject those IDs forever. Checkpoints carry the watermark and all unacknowledged receipts. A duplicate still in the window returns its full original result without a second side effect.

The reference lease is 60 seconds with renewal every 20 seconds. Record a renewal or fence against the observed generation and last renewal in the journal. Elapsed time can trigger a fence proposal. Only a committed fence revokes authority. A concurrent renewal must defeat a stale expiry proposal through revalidation. Fencing releases session pins and locks and rejects late writes, including uploads completed before the fence. Already pinned read plans may finish within their ticket lifetime. Reads started after a fence require a fresh valid session. Keep a fenced session's retry watermark/tombstone and outstanding receipts so its authenticated owner can resolve historical outcomes.

An open description holds an inode reference, granted rights, status flags and a shared cursor. A fresh open gets a distinct description. Duplicated descriptors share one description. Serialize cursor-changing read, write, seek and status-flag operations at its owning agent. An intercepted sequential append advances the cursor to the assigned offset plus the returned count. Positional operations leave it untouched. Reference changes that can free an unlinked inode must be committed or conservatively pinned until a committed session fence. Agent restart either reattaches a proven live description with its cursor or returns `ESTALE` and resolves outstanding op IDs before allowing a new mutation. Seeking or writing through an accidentally reused handle is forbidden.

`GetOutcome` returns a committed result, terminal failure, cancellation, already-acknowledged result indicator, or unknown. Absence at a fresh tail alone cannot exclude an in-flight proposal. A caller can retry identical intent, or atomically cancel an unseen ID by inserting a terminal receipt before a competing mutation. A cancel that loses returns the winning outcome. On a POSIX deadline after dispatch, return `EIO` for unresolved non-idempotent work, retain its ID and block dependent operations until resolution. The native API exposes `INDETERMINATE(op_id)`. Neither path automatically retries an uncertain append under a fresh ID. Once a POSIX call has returned an unknown outcome, a new application call is a distinct request.

## Filesystem API

Expose an async Rust API and a versioned blocking C ABI. Both address one volume per client. Paths in the native API are length-delimited Unix bytes. An absolute path starts at that volume's root. A relative path starts at a supplied directory handle. A component is limited to 255 bytes, an input pathname to 4,095 bytes excluding a C terminator, and a lookup to 40 symlink traversals. Resolve components in order, including symlinks before a following dot-dot. Follow the last symlink according to the operation and its flags. A trailing slash requires a directory. Empty paths give `ENOENT` unless an explicitly supported descriptor operation applies.

| Family | Required operations | Contract |
| --- | --- | --- |
| Session and discovery | connect, capabilities, open-root, renew, get-outcome, cancel, close-session | Return volume UUID, durability class, protocol version, limits and features. Refuse incompatible requirements before issuing writable handles. |
| Namespace | lookup/stat/lstat, access, mkdir, rmdir, link, symlink, readlink, unlink, rename | Check parent search/write rights as applicable. Reject cross-volume link or rename with `EXDEV`. Two-name mutations evaluate both names at the commit revision. |
| File handles | openat/create, duplicate, close, fstat, setattr, chmod, chown, utimens, truncate/ftruncate | Creating with both `O_CREAT` and `O_EXCL` has one winner. A writable `O_TRUNC` opens and truncates atomically. Reject a directory as a writable file. Check the requested access mode on every handle operation. |
| Data | read, write, pread, pwrite, readv, writev, explicit append, seek | EOF returns zero. A zero-length I/O on a valid handle returns zero without changing offsets or times. Vectors act on their concatenation. Return count and assigned start for an explicit append. Support SEEK_SET, CUR and END with checked offsets. |
| Enumeration | opendir, readdir(cookie, limit), rewinddir, closedir | Enumerate dot, dot-dot, then raw names in unsigned byte order from a pinned revision. Cookies are opaque and scoped to the cursor. Rewind establishes a new snapshot. A page ending at a deletion or rename cannot duplicate or skip an entry in the pinned snapshot. |
| Barriers and administration | fdatasync, fsync, fsyncdir, statfs | A new file has size zero. `statfs` reports configured logical capacity, committed live use and available inode quota. Report physical/retained bytes separately in administration metrics. |
| Locking | flock shared/exclusive/unlock, POSIX GETLK/SETLK/SETLKW | One authoritative conflict decision across all entry points. Support nonblocking conflict, blocking acquisition, unlock and cleanup on owner death. |

**Namespace rules.** Link count for a regular file or symlink is its number of names. A linked directory reports two plus the number of immediate subdirectories. Forbid hard links to directories. Rename over another hard link to the same inode succeeds without changing either name. Ordinary rename can replace a compatible destination, including an empty directory. Reject wrong type, a nonempty destination directory, moving root or forming an ancestor cycle. Support `RENAME_NOREPLACE` atomically. Remove the victim's last name and retain existing opens. Update parents, link counts and changed inode versions in the same item. An exclusive create that loses returns `EEXIST`. A directory removed while open permits use of its existing enumeration snapshot and rejects new child creation.

**Permissions and attributes.** Apply Unix owner/group/other mode bits, effective uid, primary and supplementary groups, umask, sticky-directory deletion/rename restrictions and setgid-directory group inheritance. Apply umask exactly once. A privileged owner mapping must be explicit at the gateway. Default to root squashing for remote users. Keep access granted at open across a later chmod, and check current credentials for new opens and metadata changes. Clear set-ID bits on content or ownership changes where Linux requires it. Persist ctime and mtime as part of the ordered mutation. The reference profile uses `noatime` and stores an initial atime and explicit `utimens` updates. `stat` exposes stable device/inode IDs, 64-bit size, link count and mode through every interface.

**Writes and pressure.** A nonempty accepted unit either commits its entire selected prefix or commits nothing. Select the prefix before forming the logical intent and declare it in the result. On size-limit overflow return `EFBIG`, or commit the representable nonempty prefix and return that short count. Reject a negative file offset with `EINVAL`. Read past EOF returns zero. A quota failure produces `EDQUOT`, insufficient physical or staging capacity can produce `ENOSPC`, and failure after a verified read prefix may return the prefix with the error reported on demand for the remaining range. Return an error if zero bytes can be verified. Userspace stdio flushes its own buffers before the filesystem can acknowledge those bytes.

**Locks.** Serialize grant, conversion and release against current lock state. POSIX record locks use a process-owner token and half-open byte intervals, with length zero extending to EOF and beyond. Coalesce or split same-owner locks. Closing any descriptor for that inode held by that owner releases its POSIX locks. A forked child gets a new POSIX owner. `flock` locks use the open-description owner, survive dup/fork, and release on final close. The two lock classes have separate conflict tables. Locks are advisory. A waiter sleeps outside the journal worker and revalidates when woken. Nonblocking conflicts return `EAGAIN`/`EWOULDBLOCK`. Cancellable waits returning `EINTR` must leave no grant. Detect a blocking record-lock cycle and return `EDEADLK`. [Linux record locking](https://man7.org/linux/man-pages/man2/fcntl_locking.2.html) · [Linux flock](https://man7.org/linux/man-pages/man2/flock.2.html)

### Native call and transport conventions

The following C signatures fix the calling convention for the common data path. The header supplies opaque client/handle types, fixed-width fields in options, errors and results, and size/version fields for extensible structs. Caller-owned data and path buffers remain valid for the duration of a blocking call. A successful open gives the caller one owned handle to close. Every function returns zero or a typed status and writes results into out parameters on success. These names belong to the proposed `s3afs_v1` ABI.

```c
int s3afs_v1_connect(const s3afs_options *options, s3afs_client **out);
int s3afs_v1_next_op(s3afs_client *client, s3afs_op_id *out);
int s3afs_v1_openat(s3afs_client *client, s3afs_handle *directory,
                    s3afs_bytes path, uint32_t flags, uint32_t mode,
                    s3afs_op_id op, s3afs_handle **out);
int s3afs_v1_pread(s3afs_handle *file, void *dst, size_t len,
                   int64_t offset, size_t *nread);
int s3afs_v1_pwrite(s3afs_handle *file, const void *src, size_t len,
                    int64_t offset, s3afs_op_id op, s3afs_write_result *out);
int s3afs_v1_append(s3afs_handle *file, const void *src, size_t len,
                    s3afs_op_id op, s3afs_write_result *out);
int s3afs_v1_fsync(s3afs_handle *file);
int s3afs_v1_get_outcome(s3afs_client *client, s3afs_op_id op,
                         s3afs_outcome *out);
int s3afs_v1_close(s3afs_handle *file, s3afs_op_id op);
```

The client allocates OpIds through its session. A null directory selects the volume root. The write result includes `start`, `count`, `revision` and the logical OpId. A caller receiving `INDETERMINATE` passes the same ID to `s3afs_v1_get_outcome`. Native `pwrite` always selects the requested offset. Native `append` and sequential write on an append description select EOF. Linux adapters implement Linux `pwrite` on an `O_APPEND` descriptor by selecting EOF while preserving the descriptor cursor. [Linux pread and pwrite](https://man7.org/linux/man-pages/man2/pwrite.2.html)

A gateway exposes versioned HTTP/2 RPC at `POST /fs/v1/rpc` with `application/cbor`. The envelope contains `version, volume, session, generation, method, args` and, for mutations, `sequence, intent_hash`. Replies carry `status, result, revision` and the operation ID where present. Hello and session creation precede session-scoped calls. Large I/O uses `PlanRead`, `StageWrite` and `CommitWrite`. Plans bind exact ranges and revision, stage tickets return verified pack references, and CommitWrite validates the ticket/handle relationship before publication. Tickets authenticate with the gateway data endpoint, scoped to a single direction and principal. Inline payloads use the ordinary RPC. Authentication and transport errors are distinct from a filesystem errno in a valid response. Local agents may carry the same requests over a Unix socket with authenticated peer credentials and bounded shared buffers.

| Failure seen by a caller | Native status or Linux errno |
| --- | --- |
| Bad handle or access mode, revoked session or expired cursor | `EBADF` for the wrong descriptor or access mode, `ESTALE` for a revoked handle or cursor. |
| Missing component, non-directory prefix, directory where a file is required | `ENOENT`, `ENOTDIR`, `EISDIR` respectively. |
| Permission or ownership check fails, read-only volume | `EACCES` or `EPERM` according to the operation, or `EROFS`. |
| Existing exclusive name, nonempty directory, symlink loop, oversize name | `EEXIST`, `ENOTEMPTY`, `ELOOP`, `ENAMETOOLONG`. |
| Retryable load shedding before admission, deadline before dispatch | `EAGAIN` with retry hint in native status, or `ETIMEDOUT` for the deadline. Internal CAS contention is retried within the budget. |
| Corrupt committed data, service unavailable, uncertain mutation | `EIO` for integrity or an uncertain POSIX mutation, `EHOSTUNREACH`/`ETIMEDOUT` for established transport failure before mutation. Native status preserves cause and OpId. |
| Unsupported operation on a managed object | `EOPNOTSUPP`, or the Linux operation-specific error such as `ENODEV` for an unsupported mapping. Unknown required format features give `EPROTONOSUPPORT`. |

## Linux FUSE interface

1. Provide a libfuse 3 low-level daemon and `s3afs mount --volume NAME --mountpoint PATH`. The command returns success once the mount is ready for lookup. A mount establishes a volume session, maps root to `FUSE_ROOT_ID` (1) and supplies stable inode IDs/generations. `LOOKUP` acquires protocol pins, `FORGET/BATCH_FORGET` subtract lookup counts, and `OPEN/CREATE` acquire independent open references. Bind `fh` to the description. Delay freeing unlinked inodes while either count or a snapshot still needs them. Session fencing cleans up after an unclean unmount.
2. Map lookup/getattr/setattr, create/open, mkdir/rmdir, link/symlink/readlink, unlink/rename, read/write, opendir/readdir/releasedir, flush/release, fsync/fsyncdir, statfs and lock callbacks to the API. Negotiate atomic open-truncate and distributed lock capabilities on supported kernels. Use the kernel credential context with a trusted supplementary-group mapping. Acknowledge interrupted requests through their existing outcome path. Set a bounded `max_background` and `max_write`. Give barriers and releases access to a reserved control queue.
3. Set `FOPEN_DIRECT_IO` on regular file opens. Disable writeback cache, kernel readahead of file data, cached directory enumeration and direct-I/O shared mmap. Set `attr_timeout`, `entry_timeout` and `negative_timeout` to zero. In low-level replies use validity zero for attributes, positive and negative entries. Use invalidation notifications only as hints. Do not negotiate a kernel cache capability that can satisfy fresh reads/attributes or negative lookups across a remote commit. [Linux FUSE I/O modes](https://docs.kernel.org/filesystems/fuse/fuse-io.html)
4. For append-mode WRITE the daemon must use the gateway's atomic append and honor current request flags, including changes via `F_SETFL`. A kernel-supplied write offset can be stale relative to other mounts. For other writes pass the explicit request offset. Negotiate request size and avoid asynchronous splitting/reordering of the fragments of a single descriptor write when ordering matters. The FUSE write reply conveys a byte count. It cannot report the server-assigned append start to the kernel. On concurrent remote appenders an application's local `SEEK_CUR` after append can therefore differ from the committed EOF. Programs needing the assigned interval can obtain it directly through the native API. [libfuse open and write contracts](https://libfuse.github.io/doxygen/structfuse__lowlevel__ops.html) · [Linux FUSE protocol structures](https://github.com/torvalds/linux/blob/master/include/uapi/linux/fuse.h)
5. Expose snapshot cookies through the offset field of READDIR. Each FLUSH reports outstanding errors and releases the closing owner's POSIX locks as appropriate. FLUSH may repeat after dup/fork. RELEASE drops the final kernel handle and cannot be the sole place to report a write failure. FSYNC and FSYNCDIR perform the specified barriers. Clean unmount drains admitted requests and fences the session. On forced unmount the surviving gateway can resolve already-submitted intents.

## Linux LD_PRELOAD interface

The v1 direct profile must work with **no FUSE mount**. The loader setting selects the library for a process, `S3AFS_ROOT` selects an absolute component-boundary prefix, and `S3AFS_VOLUME` selects a configured volume. Credentials come from the authenticated agent. A prefix of `/team` must not claim `/team2`. An agent outage on a managed path returns an error even if an ordinary local directory happens to exist at that path.

| Surface | Required behavior for managed paths or descriptions |
| --- | --- |
| Names and metadata | Cover open/openat/creat and large-file/fortified libc aliases used by the target ABI, stat/lstat/fstat/fstatat/statx, access, mkdir/rmdir, link/symlink/readlink, unlink/rename and their supported *at variants, chmod/chown, utimens and truncate. Resolve relative paths through real or virtual dirfds and the process CWD. |
| Descriptors and data | Cover close, read/write, pread/pwrite, vectored equivalents, lseek, ftruncate, fsync/fdatasync, dup/dup2/dup3, relevant fcntl commands and flock. Preserve `errno`, short counts and access mode. `F_GETFD/F_SETFD` are per descriptor, `F_GETFL/F_SETFL` affect the shared description. |
| Buffered files and directories | Cover fopen/fdopen/freopen, fileno/fclose, flushing, seeking and buffered stdio through a managed stream, plus opendir/fdopendir/readdir/closedir, dirfd and cursor operations. libc internally calling a hidden read or open must not cause normal stdio to touch an anchor as a data file. Qualify the exact glibc ABI, including large-file symbols. |
| Process state | Cover chdir/fchdir/getcwd for a virtual CWD, fork, exec-family handoff and descriptor cleanup including supported close_range use. Relative *at calls on a managed dirfd remain relative to that directory after rename. Cross-volume two-name operations return `EXDEV`. |

**Routing.** Track the namespace while walking components. Resolve a managed symlink at its actual position, then process the remaining components. For Linux interfaces an absolute symlink target restarts at the process root and dot-dot at the volume root can leave the managed prefix. The native API uses its volume root. Preserve `AT_SYMLINK_NOFOLLOW`, `O_NOFOLLOW`, `O_DIRECTORY`, `O_EXCL` and empty-path descriptor flags where advertised. Ordinary unmanaged descriptors and paths delegate to the next libc implementation. Guard loader initialization and agent I/O against recursion. A host-side alias into a mountless prefix that an unhooked kernel lookup would traverse is outside direct-profile path discovery. The FUSE mount is the kernel-resolved namespace for those paths.

**Descriptors.** Return real closeable, duplicable kernel descriptors. The reference design uses a distinct private `O_PATH` anchor per open description and keeps the authoritative offset and file state in the broker. Raw data I/O to such an anchor fails. The hook validates descriptor identity on reuse and the agent verifies the passed anchor and peer principal when reattaching. Unhooked metadata calls can observe the anchor. A real descriptor number alone cannot grant access. Handle dup2/dup3 replacement and implicit close atomically with respect to the registry. A failed dup2 must preserve its target. Native-to-managed and managed-to-native replacement must both work.

**Fork and exec.** Serialize registry changes around fork. Reestablish process transport and POSIX lock owner in the child, outside the async-signal-sensitive fork handler. Parent and child must retain the same open-description offset and flock owner. For exec into a supported preloaded process the broker holds a short-lived handoff of surviving anchors and virtual CWD. The new library validates inherited anchors with the agent, restores mappings and accounts for close-on-exec descriptors and the locks their closure releases. Failed exec preserves the old mappings. Observe process death and retire references even if destructors never run. An executable that needs working inherited descriptors across an exec that removes the preload library must use real FUSE descriptors from the outset.

### Compatibility matrix

| Feature | Native | FUSE mount | Mountless preload |
| --- | --- | --- | --- |
| Buffered regular-file API, namespace, fsync, directories, advisory locks | Required as specified | Required for supported kernel operations | Required for listed libc/stdio calls |
| Static ELF, direct syscalls and hidden libc entry points | Explicit API calls | Kernel path works for supported operations | Calls can bypass interposition. Qualify each executable and libc combination. |
| Secure-execution/set-ID programs | Authenticated API context | Kernel path with mount permissions and `nosuid` | Loader restrictions apply. Use the mounted path. |
| File-backed shared writable mmap and database WAL shared memory | Outside v1 | Disabled in the coherent direct-I/O profile | Managed mmap returns `ENODEV`. |
| Private file mapping, io_uring, splice/sendfile and copy_file_range | Outside native v1 | Kernel-dependent. Advertise only qualified operations. | Wrapped unsupported calls return their documented error. Raw syscall paths bypass the library. |
| Passing descriptors to other processes via SCM_RIGHTS, /proc/self/fd reopening, exec of a managed executable | Explicit native handles scoped to their session | Real kernel descriptors and VFS execution subject to mount policy | Outside the direct profile. For cross-process fd passing select a mounted descriptor at open. |
| Devices, FIFOs, Unix socket nodes, ACLs, user xattrs, mandatory locks, fallocate hole-punch, rename exchange | Outside v1 | Reject unsupported managed operations | Intercepted managed operations reject unsupported flags or features. |

The certified direct workload must run without recompilation, binary modification or a mount. Programs that perform a raw syscall cannot be guaranteed a particular hook-generated errno. In particular the hook must never advertise transparent support for arbitrary Linux binaries. [Linux dynamic loader and secure execution](https://man7.org/linux/man-pages/man8/ld.so.8.html)

## Operations and capacity

**Security boundary.** Authenticate remote sessions over TLS. Local gateway tokens, peer tokens and storage credentials stay in the trusted service. Authenticate Unix socket peers with kernel credentials and bind uid/gid/group mapping to a configured identity domain. The FUSE daemon must act for the request's caller. The preload library is application-controlled and cannot decide its caller's rights. Sign or server-store data tickets, make their destinations non-forgeable, check bounds on every range, and scope caches by volume and authorized principal when they contain plaintext. Default multi-user mounts to `nosuid,nodev`. Mounting with `allow_other` requires a configured identity map and gateway permission checks. Redact paths when configured, bearer tokens, ticket material and file contents from diagnostics.

**Capacity and backpressure.** Format sets logical-byte and inode quotas. Count a hard-linked inode once and charge an open unlinked inode until its last pin is released. Reserve and release logical capacity in the metadata commit. Report live logical size, referenced physical bytes, retained historical bytes and unresolved/orphan estimates separately. Obtain actual billed storage from a backend inventory. Enforce maximum queued operations, staging bytes, concurrent fetch bytes and deadlines per agent and gateway. A rejected request before admission may be retried with its original logical ID. Bound exponential backoff with jitter, honor proxy retry hints, and stop foreground retries at the caller deadline while preserving sent intents.

| Reference setting | Initial value | Enforcement |
| --- | --- | --- |
| Inline write and integrity unit | At most 4 KiB inline, at most 64 KiB per external integrity unit | Inline only where the entire BATCH fits. A worker validates each unit before returning slices. |
| Pack sizes | 64 KiB target for random I/O, 4 MiB for streaming I/O | One immutable append per pack, capped by configured proxy payload limit. Underfilled packs may flush on a deadline. |
| Journal batching | Up to 128 operations, 1 MiB total framed bytes, 1 ms maximum intentional wait | Flush earlier for a pending barrier or size bound. Queueing and backend service time are measured separately. |
| Per-agent data I/O | 16 parallel fetches, 64 MiB in-flight fetch data, 128 MiB staging, 256 MiB immutable cache | Account for buffers before issue. Use a bounded eviction policy and per-session fairness. |
| Gateway admission | 4,096 queued operations and 512 MiB staged bytes per instance | Throttle at the first bound reached. Keep at least one slot for control traffic at each service layer. |

These are filesystem settings, distinct from the proxy's manifest limits and configurable HTTP admission. Budget proxy buffers for the actual number of active calls and full fetched segments. A 4 KiB cold read that intersects a 4 MiB direct-mode pack can cause a 4 MiB backend fetch. Packing random data into 64 KiB objects bounds this particular amplification at 16× for an aligned 4 KiB access that stays within one pack. Record cross-boundary and metadata costs separately.

In direct mode, an uncontended journal append typically costs one manifest GET, one payload PUT and one conditional manifest PUT. A batch of 64 inline writes shares those three requests. Each separately uploaded pack incurs its own append cost. The baseline proxy retains old packs and offers no virtual-object deletion. Include retained and orphaned storage, freshness checks and checkpoint traffic when reporting the cost per useful GiB. [Proxy operation costs and retention](https://github.com/s1liconcow/s3-append-proxy/blob/1ba669d3d29acbfc42ca1d2321749156dde35a68/docs/s3-semantics.md)

**Recovery and administration.** Provide read-only format inspection, journal verification and reachability scanning. On mount, verify superblock identity, predecessor seal, root page, replay structure and any pages read. A deep scrub additionally checks every reachable page, extent interval, digest, directory parent/name, link count and quota total at a pinned revision. Refuse writable service on a committed journal integrity failure. Repair into a fresh prefix using a known-good recovery point. Never truncate a reported committed record to regain availability.

A recoverable backup contains the descriptor, checkpoint root and reachable graph, the necessary journal suffix, and every referenced payload. Include protected historical roots if preserving cursors or replay receipts requires them. Record the source UUID, epoch, revision and hash inventory. In replicated mode wait for confirmed archived copies of the entire graph or export through the live quorum and verify each copied object. A copied metadata shard or the latest S3 journal alone does not establish a recoverable backup.

For offline space reclamation, stop new admissions, resolve pending mutations, close cursors and fence all old sessions. Commit a volume-wide read-only fence and select the final source revision after that fence. Every gateway, including one restarting on the old route, must check it before accepting a mutation. Copy the live namespace and bytes under a new UUID in a fresh exclusive prefix, preserving inode IDs, attributes, holes and allocator high-water marks. Prior handles and OpIds retain their old volume identity. Keep the old result history available for its promised retention period. Change the human volume mapping only after independent readback, a namespace/byte comparison and a restore probe. Retire the old storage only after the operating retention policy permits it. Online deletion by age or bucket lifecycle is unsafe with outstanding writers and readers.

**Observability.** Export per-class latency histograms for lookup, read-plan, data fetch, stage, queue, publish, fsync and recovery. Count operation IDs replayed, CAS conflicts, unknown outcomes, fences, lock waits, cache hits, verified and delivered bytes, backend requests, manifest sizes, checkpoint duration, replay bytes, storage utilization and archive lag. Correlate an operation, batch and append receipt without logging credentials. Report client-visible failures and short counts separately from internal retries.

## Performance qualification

Use four Linux client hosts (at least 8 vCPUs, 16 GiB RAM and 10 Gb/s each), two filesystem gateway hosts (16 vCPUs, 32 GiB RAM and 25 Gb/s each), and a same-region S3-compatible backend. For the replicated profile use three separate 16-vCPU hosts with durable local NVMe, 25 Gb/s links and four fixed Raft shards. Keep client, gateway, proxy and object-store implementation versions and placement in the report. Measure inter-host RTT. Size staging to complete the run and report the provisioned limits, proxy concurrency and all tunable deviations.

Run 1, 4, 16 and 64 concurrent workers across the four clients. For throughput workloads use disjoint files except where specified. Take the median of three independent 5-minute measured intervals after 60 seconds of warmup, and require latency thresholds in each measured interval. Use unique data or disjoint ranges for cold reads, a dataset larger than twice the combined configured caches, and a fresh cache namespace on each cold run. Report cold and warm runs separately. Verify output digests and final sizes. An errored or corrupt run fails. Include journal rotation, split read sizes and all publication/barrier time in the appropriate filesystem run.

| Workload | Proposed release gate |
| --- | --- |
| Sequential read, 1 MiB per call, 64 independent streams | Each frontend reaches at least 70% of a verified raw proxy-range baseline on the same backend, concurrency and request distribution. Replicated profile also reaches 600 MiB/s aggregate. |
| Sequential write, 4 MiB calls, one fsync per 64 MiB and at close | Each frontend reaches at least 60% of the matching raw proxy immutable-pack append throughput. Replicated profile also reaches 350 MiB/s aggregate. Count acknowledged logical bytes once, and report archive drain rate and time to catch up. |
| Shared-file append, 64 independent appenders, 4 KiB records | Native and preload aggregate at least 4,000 ops/s with p99 ≤30 ms on replicated SSD, and 800 ops/s with p99 ≤120 ms on direct S3. Run FUSE with one WRITE per test record and apply the same gate. All records parse exactly once. |
| Hot directory metadata, 64 clients looking up and stating 10,000 existing names, churn from a separate client | For each frontend, warm p99 ≤20 ms on replicated SSD and ≤100 ms on direct S3. Include freshness checks. Verify visibility of create, rename and unlink after acknowledgment. |
| Random 4 KiB pread/pwrite, 70/30 mix on fragmented 16 GiB files | Publish p50/p95/p99, useful IOPS, backend bytes per useful byte, index misses and retained bytes. For aligned cold single-unit reads in the random-pack layout, data fetch amplification ≤16×, excluding separately accounted metadata and retries. |
| Cold mount after at least 100 sealed epochs | Discover the tail with logarithmic epoch probes and replay at most 32 MiB of BATCH bytes plus bounded control frames for a stationary volume. First targeted lookup loads only its required checkpoint path(s). Report wall time and page GETs. |

For the raw baselines use the same proxy class, object sizes, admission bounds, read verification, client hosts and network route. Benchmark the native API directly, run a syscall workload against the FUSE mount, and run a dynamically linked libc workload with only preload enabled. For FUSE, record negotiated `max_write`, protocol request counts per syscall and kernel version. For preload, record libc version and which calls followed the managed path. Report per-client throughput, aggregate throughput, p50/p95/p99 latency, CPU, peak RSS, storage requests/GiB, CAS retries, batch fill, and error counts. Report quorum-acknowledged and archive-sustainable write rates separately. A single-stream or single-client number cannot satisfy a multi-client gate.

## Acceptance tests

Use a byte-array file and directory-tree reference model plus a recorded invocation/completion history. Check real-time precedence, returned values, committed revisions, roots, byte ranges and logical operation identities. Run at least two independent gateways and three clients, with each interface serving as writer, observer and namespace mutator in turn. Use deterministic storage faults for replay and an actual multi-host filesystem/proxy integration run for release evidence.

| ID | Scenario and required outcome | Contract |
| --- | --- | --- |
| T01 | Native creates and writes a file, FUSE renames across directories, preload opens the new path and checks bytes. Reverse the roles. Prime positive and negative caches on the observing client first. Old-name lookups after rename return ENOENT. | FS-01, 02, 04 |
| T02 | Race exclusive create, two same-target renames, a directory moved into its descendant, and rename over an open destination. Each legal history has one atomic result per call. Observe both parents together at one catalog revision and verify links, parent pointers and inodes. | FS-01, 04 |
| T03 | Overlap and disjoin writes from multiple hosts, race append against truncate, shrink then extend, and write well beyond EOF. Verify every attainable result against a serial order, zeros in holes, bytes outside overwritten ranges and correct short counts. | FS-01, 02, 03 |
| T04 | Append unique fixed-length records to one inode, lose successful replies, retry through another gateway, then replay after rotation and restart. Check record set, offset uniqueness, digest, counts and exact original results. Retry with different intent under an old ID and below the acknowledged watermark. Neither can publish. | FS-01, 03, 05 |
| T05 | Pause a reader after its plan, overwrite/truncate/unlink from another host, then resume. The accepted read returns its pinned bytes. A later read uses the new layout. Race readdir pages with deletion and rename, then rewind. | FS-02, 04, 06 |
| T06 | Kill workers before and after pack confirmation, before and after BATCH publication, during checkpoint upload, after SEAL and before successor BEGIN. Race two rotators and late old-epoch writes. Verify acknowledged data, strict epoch continuity, bounded replay and absence of visible orphan bytes. | FS-01, 05, 06 |
| T07 | Partition a client, fence it, reuse its old path and attempt an old mutation. Its handle is stale. Race a renewal with fencing. Remove a single voter, then lose a shard majority. Confirm class-specific success, loss of availability at the boundary and recovery on the original durable voters. Test direct-S3 timeout separately. | FS-04, 05, 06 |
| T08 | Exercise negative offsets, zero-length writes, quota exhaustion, truncated range bodies, bad digests, damaged frame lengths, missing pages and unknown required format bits. Validate errno or typed status, no unverified returned bytes and no partial metadata publication. | FS-02, 05, 06 |
| T09 | Run dup/dup2 replacement, fork with concurrent sequential I/O, seek, inherited close-on-exec and surviving descriptors, stdio flush, and chdir/openat around rename. Compare byte counts and shared offsets. Verify `O_APPEND` plus Linux pwrite, and separately qualify the documented FUSE cursor and split-write boundary. | FS-01, 02, 03, 04 |
| T10 | Acquire flock and overlapping fcntl locks across all frontends. Test blocking, nonblocking, interrupted wait, process close of another fd, fork, final duplicate close, owner death and client fencing. Compare grants to both ownership models. | FS-01, 06 |
| T11 | Run unmodified dynamically linked `cat`, `sha256sum` and `tar` create/list/extract on ordinary files in an unmounted preload prefix, and on a FUSE mount. Compare file trees and hashes. Also run a static reader on FUSE, a raw-syscall probe to characterize preload bypass, and a rejected shared mmap. Assert managed failures never write through to a local lookalike path. | FS-02, 04, 06 |
| T12 | Run two principals with different uid/group mappings. Check sticky directories, group changes, hard-link authorization, chmod after open and denied new opens. Request an adjacent packed file's bytes with a copied or widened ticket. Deny it without leaking contents. | FS-04, 06 |
| T13 | Saturate queues, retain an unlinked open file, force manifest-byte and entry rotation thresholds independently, and hold an ambiguous commit while a retry arrives. Check memory bounds, service for control traffic and receipt resolution after capacity recovers. | FS-01, 05, 06 |
| T14 | Restore an independently verified recovery point into a fresh prefix, including a file with inline, packed and sparse ranges. Cut over, restart an old gateway and submit an old write. Verify the source fence, restored tree/digests, allocator state and declared new volume identity. | FS-04, 05, 06 |

Record random seeds, schedules, request boundaries, configurations and the complete history for any failing case. Include a negative control that deliberately omits the expected journal offset or accepts an old session generation. The checker must catch duplicate or lost effects and pass the same schedule on the correct implementation. Prior proxy and B+ tree verification is evidence for their storage primitives. Filesystem conformance requires these cross-interface histories and the performance runs above. [Existing multi-client verification approach](https://github.com/s1liconcow/s3-append-proxy/blob/1ba669d3d29acbfc42ca1d2321749156dde35a68/crates/s3-proxy-client/README.md#multi-client-verification)

# Join admission security status

## Local data-directory trust boundary

On Linux, resume validation requires a data directory owned by Sparrow's
effective UID with mode `0700`, trusted ancestors, and existing Raft database
files owned by that UID, mode `0600` (no group/other permissions), regular,
non-empty, and single-link. It checks file metadata through `O_PATH` descriptors;
it does not open or chmod the SQLite database, so closing the inspection handle
does not release this process's SQLite POSIX locks. Unsafe or unsupported
metadata is rejected without repairing or replacing existing files. Resume
metadata inspection fails explicitly on non-Linux systems until an equivalent
lock-preserving implementation is provided.

This boundary assumes the service uses a dedicated OS identity and that no
untrusted process shares that UID or can write the data directory. Directory
permissions isolate other unprivileged UIDs, but they do not protect against a
hostile process with the same UID, root, or a host administrator. In particular,
the metadata check and SQLite's later path-based open are not atomic against a
same-UID attacker who can rename or replace files. Use process/UID isolation for
that threat; Sparrow does not claim to close that race with `O_PATH`, a directory
mode, or cooperative locks.

## Current fail-closed behavior

The CLI `cluster join` and `cluster token` actions return an explicit error before
reading or writing node credentials. The legacy `SPARJOIN2` format carries the
permanent operational private key, so it cannot provide a separate, short-lived
bootstrap credential or prove which holder is the intended node.

The network `/raft/add_learner` route cannot create membership. It only allows an
already committed node to acknowledge its own exact member address. This prevents
an unauthenticated or merely CA-certified non-member from admitting itself. The
local Raft API still has a trusted in-process learner operation; it is not exposed
as an administrative CLI/API admission workflow and must not be used to provision
remote nodes under the legacy token format.

AppendEntries and snapshot RPCs require a committed voter, matching certificate
ID, SPKI fingerprint, and generation in the replicated active-identity record.
Vote RPCs require the same identity binding and voter role. The only
non-voter exception is founder node 1 sending to an uninitialized joiner before
its first applied log entry. Vote RPCs remain voter-only. This preserves the
initial founder replication path while rejecting learners and unknown identities
before their forged term or snapshot reaches OpenRaft.

## Minimal administrative protocol required before enabling remote joins

The safe administrative alternative avoids sending an operational private key
or a reusable bootstrap token. The local preparation and cryptographic primitives
below now exist, but the Raft-connected administrator workflow remains unimplemented:

1. On the new node, `sparrow node prepare --node-id N --address HOST:PORT`
   generates a private operational key with owner-only file permissions and a
   CSR under `<data_dir>/node-identities/N/` (directory mode 0700; files mode
   0600 on Unix). Retry reuses the same key and validates the persisted CSR; if
   a crash leaves only the key, retry recreates the CSR from it. The operator
   transfers only the CSR and its SPKI fingerprint to the administrator over an authenticated channel;
   they compare the fingerprint out of band.
2. On the current leader, an OS-authorized administrator runs
   `sparrow cluster admit --node-id N --address HOST:PORT --csr FILE
   --fingerprint SHA256:...`. The leader validates the CSR proof of possession,
   key algorithm, canonical address, ID/generation uniqueness, and fingerprint.
   It replicates `PENDING(op_id, node_id, generation, SPKI, address, CSR)` before
   signing. A CA-signed certificate is bound to that SPKI, node ID, generation,
   and exact address. The operation may only be invoked locally by an
   administrator who can access the CA key; no unauthenticated remote route is
   an admission interface.
3. The issuer commits the selected certificate and `CERTIFIED` state before
   returning it. If it crashes before that commit, retry may sign a different
   serial, but only the certificate whose bytes/serial are committed is accepted.
   If it crashes after commit or the response is lost, retry returns the exact
   committed certificate. The private key never leaves the joining node.
4. The joiner installs the certificate and pinned CA/cluster identity, then
   performs mTLS. The leader idempotently commits `ACTIVE` for the exact key and
   generation before adding a learner. Retries reconcile membership from this
   record; they do not infer admission from membership alone. Promotion and
   overlay publication require active generation plus the appropriate committed
   membership role.
5. Removal commits a permanent generation tombstone before removing overlay or
   membership. Every RPC and overlay operation checks active SPKI/generation and
   membership after TLS identity validation. Re-admission requires explicit
   administrative rotation to a higher generation and a new key; a partitioned
   receiver that cannot prove fresh active state must reject sensitive actions.
6. CLI tests must run the real prepare/admit/join/overlay/promotion path and
   inject duplicate requests, lost responses, concurrent admissions, and process
   crashes between each durable transition, including snapshot restore.

The durable identity state machine stores `(node_id, generation,
public_key_sha256)` transitions with its applied Raft cursor. Business conflicts
are deterministic rejected results, not state-machine I/O failures. Older
pending generations are tombstoned when a newer generation is authorized;
snapshot restore and restart rebuild these records.

`sparrow node prepare --node-id N --address HOST:PORT` generates a local P-256
key and PKCS#10 CSR in a private directory. On a live founder process with its
local CA signer, `sparrow cluster admit-node --node-id N --generation G
--address HOST:PORT --csr CSR.pem --approve-fingerprint SHA256` sends the CSR
through `node-admission.sock`. The socket is owner-only (0600) under the private
data directory and checks Unix peer credentials against the daemon effective
UID. The operator must compare the displayed CSR SPKI fingerprint out of band.
The process verifies CSR proof of possession, node ID and fingerprint, commits
authorization through Raft, signs only the approved key/address/generation,
commits the exact certificate bytes, activates that identity through Raft, and
idempotently registers the node as a non-blocking Raft learner at that approved
address. No private key leaves the joining node. A retry returns the committed
certificate; if signing occurred but its record did not commit, a later retry
may sign another serial, but only the certificate committed in Raft is returned
or accepted. A retry after certificate record but before activation completes
activation and learner registration before returning.

With `founder-pin.json` persisted via `cluster pin-founder`, the joining node
runs `sparrow cluster join-admitted <LEADER_ADDR> --node-id N --ca <CA.pem>
--cert <NODE.pem> [--listen <HOST:PORT>]`, which reads the local operational
private key from `<data_dir>/node-identities/N/operational-key.pem`, installs
`certs/` atomically, starts Raft mTLS, consumes its one-time admission via
`/raft/add_learner`, and waits until replicated membership and active identity
are applied locally. `sparrow cluster promote --node-id N` then promotes the
caught-up learner to voter via `node-admission.sock`. Legacy `SPARJOIN2`
`cluster join-token` and `cluster join` remain permanently disabled.
`sparrow cluster resume --node-id N` reopens the existing log and state machine
stores; it does not initialize membership. It refuses missing or
unsafe stores and requires the persisted membership to contain the local node.
For non-founder nodes it also requires the local leaf to exactly match the
committed active certificate, key fingerprint, and generation. On founder 1,
the local admission socket is restored only when the internal CA signer is
present. External TLS configuration has no local signer interface, so the
admin socket remains unavailable in that mode.

For each TLS request, the acceptor extracts the leaf SPKI SHA-256 and the
canonical `urn:sparrow:node:N:generation:G` URI from the verified certificate.
The handler then checks the authenticated ID, exact active replicated key and
generation, and committed membership. AppendEntries, snapshots, and votes also
enforce voter/leader roles. This occurs at request handling time rather than
only at TLS handshake, so a still-open HTTP/TLS connection is denied after the
local Raft state applies a revocation. Invalid identity state fails closed.

Partition limit: a disconnected receiver cannot learn that another partition
committed a revocation. It may continue to accept Raft transport from the
previously active member according to its last applied state; Raft quorum is
still required to commit new cluster state. Thus revocation takes effect on a
node when the tombstone is applied there, not instantaneously across a network
partition. This does not establish immediate global revocation or safe reads
from stale replicas. Remote join stays disabled until a provisioned joiner can
pin the founder identity before bootstrap and the complete two-node join,
promotion, and overlay path is tested. The initial-founder bootstrap exception is strictly scoped to node `1` while founder bootstrap has neither completed (`ACTIVATE` on node `1` or presence of any `node_id > 1` state) nor been tombstoned (`REVOKE` / removal on node `1`), and cannot by itself prove a founder SPKI to an unprovisioned node.

The joining store must first run the local `cluster pin-founder` operation with the founder generation and SHA-256 SPKI fingerprint received through a trusted administrative channel. The pin is create-only, mode 0600 in a private directory, survives resume, and conflicting replacement fails. Because founder initialization appends `Membership([1])` and `AUTHORIZE(1)` before `ACTIVATE(1)`, replicated batches or snapshots may deliver partial founder entries before `ACTIVATE(1)` arrives; `is_founder_bootstrap_pin_allowed` keeps the bootstrap exception open strictly for that exact pinned founder until `ACTIVATE(1)` commits, any `node_id > 1` entry exists, or founder `1` is revoked/tombstoned, after which pin fallback is permanently blocked even if founder `1` is later revoked or demoted.

Outbound Raft TLS and control clients (`register_with_leader`, `register_overlay_peer_with_leader`) verify CA, address, node ID, generation URI and exact SPKI fingerprint. `expected_peer_identity` resolves strictly to the active replicated identity without pin fallback (only `expected_bootstrap_leader_identity` during `register_with_leader` uses the bounded bootstrap pin fallback). Missing, stale or revoked identities fail closed; errors do not fall back to CA-only validation. Clients disable idle pooling (`pool_max_idle_per_host(0)`) and force HTTP/1.1 (`.http1_only()`) to prevent HTTP/2 multiplexed stream reuse, attach the replicated `StoredStateMachine`, and revalidate the active peer identity immediately before sending each request.

Member removal serializes against concurrent rotation and join admission inside the Raft state machine: `remove_node` commits `begin_node_removal`, demotes any voter first while quorum still exists, commits `revoke_current_node_identities` (atomically tombstoning every non-revoked generation — authorized, recorded, or active — and marking founder bootstrap permanently completed when `node_id == 1`), removes the node from Raft membership, and finally commits `complete_node_removal`. While `removing` is recorded, `authorize`, `record_certificate`, `activate`, and `join_credential_consume` reject mutations for that node ID in Raft consensus (and `issue_local_admission` also preflights the pending-removal marker). Crash recovery after any partial step stays idempotent by re-running `remove_node`. Nodes with no registered identity can still be removed cleanly. Mutating membership and state operations remain consensus writes and stay unavailable without quorum. Fencing is explicitly bounded to Raft consensus serialization and each node's locally applied state machine: no instantaneous cross-partition or global revocation guarantee is claimed. A partitioned or stale replica continues validating against its latest locally applied state until it reconnects and applies the committed tombstones.

OpenRaft 0.10.0-alpha.22's `ChangeHandler::ensure_committed()` rejects a new
`change_membership()` call with `InProgress` only while the previous membership
log entry is still uncommitted (`effective.log_id() != committed.log_id()`).
Once a joint configuration `[C_old, C_new]` is committed (`effective == committed`),
OpenRaft's `AddVoterIds({})` (the same second-phase transition used by
`ManagementApi::change_membership`) flattens `[C_old, C_new]` to uniform `[C_new]`.
`RaftCluster::recover_joint_membership` (and `remove_node` / `promote_learner`,
plus `POST /raft/recover_joint`) therefore waits up to a bounded timeout for an
in-flight membership entry to commit after quorum returns and then runs
`change_membership(AddVoterIds({}), true)` to finalize the uniform state. If
quorum remains absent and the in-flight entry stays uncommitted, recovery and
`remove_node` fail explicitly without writing any revocation tombstone; an
operator must restore quorum of every voter set in the joint config before
retrying (or re-bootstrap from backup if quorum is permanently lost).

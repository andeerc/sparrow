# Sparrow v0.12.0 — release notes (candidate)

## Included

- Hardened Raft node admission with operation-bound authorization proofs, deterministic authorization state, replay rejection and recoverable idempotent retries.
- Strengthened snapshot/WAL handling: validate the applied-state projection before publication, preserve a committed staged snapshot on checkpoint failure, and recover forward after restart.
- Hardened private SQLite data handling and shutdown/restart lifecycle, including checked integer conversions and fail-closed handling of malformed persisted values.
- Updated rusqlite and patched transitive dependencies in the lockfile; added tests for cooldown and vote values outside SQLite's signed 64-bit range.
- The active GitHub release workflow builds Linux amd64 and arm64 binaries, publishes checksums with the GitHub Release, and pushes the versioned GHCR image plus the moving `latest` tag.

## Operational requirements and compatibility

- Use a dedicated service UID and a private data directory with the documented ownership/mode requirements. This does not protect against a hostile process sharing the same UID, root, or host administrator.
- Unsupported legacy persisted formats are rejected without automatic migration or deletion. Preserve the data directory before attempting any manual migration.
- Legacy join protocol SPARJOIN2 remains blocked.
- No migration from v0.11.0 data was implemented.

## Known limitations

- Current `cargo audit --deny warnings` scan found **0 known vulnerabilities** and six `unmaintained` advisories; it exits 1 because the CI gate denies warnings. These are maintenance-status advisories, not six confirmed vulnerabilities:
  - `bincode` (`RUSTSEC-2025-0141`): no fixed release; assess protocol/serialized-state compatibility and plan a versioned migration before replacing it.
  - `chrono` (`RUSTSEC-2026-0543`), `chrono-tz` (`RUSTSEC-2026-0555`) and `chrono-tz-build` (`RUSTSEC-2026-0559`): no fixed releases; assess timezone/DST behavior and select maintained replacements with compatibility tests.
  - `rustls-pemfile` (`RUSTSEC-2025-0134`): no fixed release; replace the PEM parser only after testing existing certificate/key fixtures and malformed-input rejection.
  - `unsafe-libyaml` (`RUSTSEC-2024-0449`): no fixed release; it is also used by `serde_yaml_ng`, so replacing one direct dependency alone does not remove the advisory. Evaluate a maintained parser and test untrusted YAML inputs and limits.
  No audit exception or advisory suppression is configured. A strict `cargo audit --deny warnings` invocation exits 1; the active remote CI uses plain `cargo audit` with `continue-on-error`, so its overall result must be reported separately from the audit findings.
- The active CI workflow treats `cargo audit` as non-blocking (`continue-on-error`). A successful overall CI status therefore does not mean the audit found no advisories; the six maintenance notices above remain visible and unresolved.
- Multi-host/WAN partitions, real Podman rootful/rootless, Linux amd64/arm64 runners, non-Linux SQLite behavior and GitHub Actions publication have not been validated on this candidate.
- Linux `cargo fmt --all -- --check` passed on the current local state. Cross-platform CI and GitHub Actions publication have not been run.
- This file is a candidate note; no release or tag has been created.

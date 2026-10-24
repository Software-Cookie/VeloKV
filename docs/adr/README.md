# Architecture Decision Records

Each ADR has four parts: context, options, decision and consequences.

| ADR | Title |
|---|---|
| [ADR-000](ADR-000-why-lsm-and-raft.md) | Use an LSM-tree for storage and Raft for replication |
| [ADR-001](ADR-001-wal-fsync-policy.md) | WAL fsync policy and group commit |
| [ADR-002](ADR-002-sstable-format.md) | SSTable file format |
| [ADR-003](ADR-003-raft-threading.md) | One event-loop thread per Raft group |
| [ADR-004](ADR-004-readindex-vs-leases.md) | ReadIndex by default, leader leases as an option |
| [ADR-005](ADR-005-state-machine-durability.md) | The Raft log is the write-ahead log of the replicated state machine |
| [ADR-006](ADR-006-smart-client-routing.md) | Smart-client routing instead of a placement service |
| [ADR-007](ADR-007-size-tiered-compaction.md) | Size-tiered compaction over contiguous runs |
| [ADR-008](ADR-008-hash-sharding.md) | Hash sharding with a consistent-hash ring |
| [ADR-009](ADR-009-virtual-threads.md) | Virtual threads for gRPC handlers and clients |
| [ADR-010](ADR-010-deterministic-simulation.md) | Deterministic simulation for fault testing |
| [ADR-011](ADR-011-peer-identity.md) | Verify the target node on every Raft RPC |

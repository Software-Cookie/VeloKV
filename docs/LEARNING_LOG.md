# VeloKV Learning Log

A dated diary of what was built in each phase, what was learned, and the bugs hit along the way.

## 2026-10-24 — Phase 0: Project setup

**Built:** Gradle 8.14 multi-module build (Kotlin DSL, version catalog), seven modules, Spotless with google-java-format, Checkstyle (400-line file limit, no Javadoc rules so `//` method comments are allowed), JaCoCo with an 80% line-coverage gate on storage and raft, GitHub Actions CI, ADR-000 and the architecture document.

**Learned:**
- A version catalog (`gradle/libs.versions.toml`) keeps every dependency version in one place; modules refer to `libs.xxx`.
- `-Werror` is applied only to hand-written modules; generated gRPC code produces deprecation warnings we do not control.
- The Gradle wrapper pins the Gradle version so the build is reproducible on any machine without installing Gradle.

**Bug hit:** Gradle was not installed on the machine, so the wrapper was generated from a downloaded Gradle distribution.

## 2026-10-24 — Phase 1: WAL and skip-list memtable

**Built:** `WriteAheadLog` with rotating segments, CRC32C per record, three fsync policies and torn-tail truncation on replay; a from-scratch `SkipList` (p = 0.25, 16 levels) with lock-free readers; `MemTable` with tombstones and size tracking; the first `LsmEngine` (put, get, delete, crash recovery by WAL replay).

**Learned:**
- Byte keys must be compared unsigned (`Arrays.compareUnsigned`), otherwise 0xFF sorts before 0x01.
- A torn write can only happen at the tail of the newest segment. Anywhere else, a bad checksum is real corruption and must not be silently skipped.
- A single-writer skip list can give readers lock-free access if each node is fully built before it is linked in, bottom level first, through volatile writes (`AtomicReferenceArray.set`).
- `Channels.newInputStream(channel)` closes the channel when the stream closes; replay must open its own stream.

**Bug hit:** the first replay implementation closed the live segment's channel after reading it, because closing the wrapping stream closes the channel. Fixed by reading with a separate `Files.newInputStream`.

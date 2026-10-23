# VeloKV Learning Log

A dated diary of what was built in each phase, what was learned, and the bugs hit along the way.

## 2026-10-24 — Phase 0: Project setup

**Built:** Gradle 8.14 multi-module build (Kotlin DSL, version catalog), seven modules, Spotless with google-java-format, Checkstyle (400-line file limit, no Javadoc rules so `//` method comments are allowed), JaCoCo with an 80% line-coverage gate on storage and raft, GitHub Actions CI, ADR-000 and the architecture document.

**Learned:**
- A version catalog (`gradle/libs.versions.toml`) keeps every dependency version in one place; modules refer to `libs.xxx`.
- `-Werror` is applied only to hand-written modules; generated gRPC code produces deprecation warnings we do not control.
- The Gradle wrapper pins the Gradle version so the build is reproducible on any machine without installing Gradle.

**Bug hit:** Gradle was not installed on the machine, so the wrapper was generated from a downloaded Gradle distribution.

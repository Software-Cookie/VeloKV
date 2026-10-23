package io.velokv.storage.wal;

// When the WAL forces written bytes to the physical disk. See ADR-001.
//   Always        - fsync after every append: no acknowledged write is ever lost, slowest.
//   EveryInterval - a background thread fsyncs every N ms (group commit): bounded loss window.
//   Never         - leave it to the OS page cache: survives a process crash, not a power loss.
public sealed interface FsyncPolicy
    permits FsyncPolicy.Always, FsyncPolicy.EveryInterval, FsyncPolicy.Never {

  // Fsync after every append.
  record Always() implements FsyncPolicy {}

  // Fsync on a fixed timer.
  record EveryInterval(long millis) implements FsyncPolicy {
    public EveryInterval {
      if (millis <= 0) {
        throw new IllegalArgumentException("interval must be positive");
      }
    }
  }

  // Never fsync explicitly.
  record Never() implements FsyncPolicy {}

  // Parses "always", "never" or "interval:<ms>" from configuration.
  static FsyncPolicy parse(String text) {
    String t = text.trim().toLowerCase(java.util.Locale.ROOT);
    if (t.equals("always")) {
      return new Always();
    }
    if (t.equals("never")) {
      return new Never();
    }
    if (t.startsWith("interval:")) {
      return new EveryInterval(Long.parseLong(t.substring("interval:".length())));
    }
    throw new IllegalArgumentException("unknown fsync policy: " + text);
  }
}

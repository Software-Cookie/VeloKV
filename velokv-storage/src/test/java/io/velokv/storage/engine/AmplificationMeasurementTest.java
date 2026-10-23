package io.velokv.storage.engine;

import static org.assertj.core.api.Assertions.assertThat;

import io.velokv.storage.common.Bytes;
import io.velokv.storage.wal.FsyncPolicy;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Random;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

// Measures write, read and space amplification for an overwrite-heavy workload and writes the
// numbers to build/amplification.txt (copied into docs/amplification.md).
class AmplificationMeasurementTest {

  @TempDir Path dir;

  @Test
  void overwriteWorkloadAmplification() throws IOException {
    int keys = 20_000;
    int writes = 200_000;
    EngineOptions options =
        EngineOptions.builder(dir)
            .memTableBytes(1024 * 1024)
            .fsyncPolicy(new FsyncPolicy.Never())
            .build();
    Random rnd = new Random(42);
    byte[] value = new byte[100];
    long maxTables = 0;
    try (LsmEngine engine = LsmEngine.open(options)) {
      for (int i = 0; i < writes; i++) {
        rnd.nextBytes(value);
        engine.put(Bytes.utf8(String.format("user%08d", rnd.nextInt(keys))), value.clone());
        if (i % 10_000 == 0) {
          maxTables = Math.max(maxTables, engine.tableCount());
        }
      }
      engine.flush();
      engine.compactNow();
      EngineStats s = engine.stats();
      long liveBytes = (long) keys * (12 + 100);
      double spaceAmp = (double) s.sstBytes() / liveBytes;
      String report =
          String.format(
              "workload: %d puts of 100-byte values over %d keys%n"
                  + "user bytes written: %d%n"
                  + "flush bytes: %d, compaction bytes written: %d, compactions: %d%n"
                  + "write amplification (SSTable bytes / user bytes, excluding WAL): %.2f%n"
                  + "write amplification including WAL (+1.0): %.2f%n"
                  + "space amplification after final compaction: %.2f%n"
                  + "max SSTables seen during the run (worst-case files per read): %d%n"
                  + "SSTables after final compaction: %d%n",
              writes,
              keys,
              s.userBytesWritten(),
              s.flushBytesWritten(),
              s.compactionBytesWritten(),
              s.compactionCount(),
              s.writeAmplification(),
              s.writeAmplification() + 1.0,
              spaceAmp,
              maxTables,
              s.tableCount());
      Files.writeString(Path.of("build", "amplification.txt"), report);
      assertThat(s.writeAmplification()).isBetween(0.5, 10.0);
      assertThat(spaceAmp).isLessThan(3.0);
    }
  }
}

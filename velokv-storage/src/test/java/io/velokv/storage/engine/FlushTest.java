package io.velokv.storage.engine;

import static org.assertj.core.api.Assertions.assertThat;

import io.velokv.storage.common.Bytes;
import io.velokv.storage.wal.FsyncPolicy;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class FlushTest {

  @TempDir Path dir;

  // Options with a tiny memtable so a few thousand writes trigger several flushes.
  private EngineOptions smallMemTable() {
    return EngineOptions.builder(dir)
        .memTableBytes(64 * 1024)
        .fsyncPolicy(new FsyncPolicy.Never())
        .backgroundCompaction(false)
        .build();
  }

  // Counts files with the given suffix in a directory.
  private static long count(Path d, String suffix) throws IOException {
    try (Stream<Path> s = Files.list(d)) {
      return s.filter(p -> p.toString().endsWith(suffix)).count();
    }
  }

  @Test
  void fullMemTablesAreFlushedAndReadBackAfterRestart() throws IOException {
    try (LsmEngine engine = LsmEngine.open(smallMemTable())) {
      for (int i = 0; i < 5000; i++) {
        engine.put(Bytes.utf8("key-" + i), Bytes.utf8("value-" + i));
      }
      for (int i = 0; i < 5000; i += 3) {
        engine.delete(Bytes.utf8("key-" + i));
      }
      engine.flush();
      assertThat(engine.tableCount()).isGreaterThan(3);
      assertThat(count(dir.resolve("wal"), ".wal")).isEqualTo(1);
    }
    try (LsmEngine engine = LsmEngine.open(smallMemTable())) {
      for (int i = 0; i < 5000; i++) {
        var v = engine.get(Bytes.utf8("key-" + i));
        if (i % 3 == 0) {
          assertThat(v).isEmpty();
        } else {
          assertThat(v).hasValueSatisfying(b -> assertThat(Bytes.string(b)).startsWith("value-"));
        }
      }
    }
  }

  @Test
  void newestLayerWinsAcrossMemTableAndTables() {
    try (LsmEngine engine = LsmEngine.open(smallMemTable())) {
      engine.put(Bytes.utf8("k"), Bytes.utf8("old"));
      engine.flush();
      engine.put(Bytes.utf8("k"), Bytes.utf8("new"));
      assertThat(engine.get(Bytes.utf8("k")))
          .hasValueSatisfying(v -> assertThat(Bytes.string(v)).isEqualTo("new"));
      engine.flush();
      engine.delete(Bytes.utf8("k"));
      assertThat(engine.get(Bytes.utf8("k"))).isEmpty();
      engine.flush();
      assertThat(engine.get(Bytes.utf8("k"))).isEmpty();
      engine.flush();
      assertThat(engine.tableCount()).isEqualTo(3);
    }
  }

  @Test
  void walDisabledEngineStillFlushesAndRecoversFromTables() {
    EngineOptions noWal = smallMemTable().toBuilder().walEnabled(false).build();
    try (LsmEngine engine = LsmEngine.open(noWal)) {
      engine.put(Bytes.utf8("a"), Bytes.utf8("1"));
      engine.flush();
      engine.put(Bytes.utf8("b"), Bytes.utf8("2"));
    }
    try (LsmEngine engine = LsmEngine.open(noWal)) {
      assertThat(engine.get(Bytes.utf8("a"))).isPresent();
      // Without a WAL, unflushed writes are gone after restart (cluster mode relies on Raft).
      assertThat(engine.get(Bytes.utf8("b"))).isEmpty();
    }
  }

  @Test
  void leftoverTempFilesAreRemovedOnOpen() throws IOException {
    Files.createDirectories(dir.resolve("sst"));
    Files.write(dir.resolve("sst").resolve("00000009.sst.tmp"), new byte[] {1, 2, 3});
    try (LsmEngine engine = LsmEngine.open(smallMemTable())) {
      assertThat(engine.tableCount()).isZero();
    }
    assertThat(count(dir.resolve("sst"), ".tmp")).isZero();
  }
}

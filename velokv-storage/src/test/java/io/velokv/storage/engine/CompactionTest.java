package io.velokv.storage.engine;

import static org.assertj.core.api.Assertions.assertThat;

import io.velokv.storage.common.Bytes;
import io.velokv.storage.wal.FsyncPolicy;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class CompactionTest {

  @TempDir Path dir;

  // Memtables big enough that only explicit flush() calls create tables, so tests control layout.
  private EngineOptions options(boolean background) {
    return EngineOptions.builder(dir)
        .memTableBytes(4L * 1024 * 1024)
        .fsyncPolicy(new FsyncPolicy.Never())
        .blockCacheBytes(1 << 20)
        .backgroundCompaction(background)
        .build();
  }

  // Counts SSTable files on disk.
  private long sstFiles() throws IOException {
    try (Stream<Path> s = Files.list(dir.resolve("sst"))) {
      return s.filter(p -> p.toString().endsWith(".sst")).count();
    }
  }

  // Writes the same 500 keys several times, flushing after each round.
  private static void writeRounds(LsmEngine engine, int rounds) {
    for (int r = 0; r < rounds; r++) {
      for (int i = 0; i < 500; i++) {
        engine.put(Bytes.utf8(String.format("key-%04d", i)), Bytes.utf8("round-" + r));
      }
      engine.flush();
    }
  }

  @Test
  void overwritesCollapseToNewestValueAndFilesShrink() throws IOException {
    try (LsmEngine engine = LsmEngine.open(options(false))) {
      writeRounds(engine, 6);
      assertThat(engine.tableCount()).isEqualTo(6);
      engine.compactNow();
      assertThat(engine.tableCount()).isLessThan(6);
      assertThat(sstFiles()).isEqualTo(engine.tableCount());
      for (int i = 0; i < 500; i++) {
        assertThat(engine.get(Bytes.utf8(String.format("key-%04d", i))))
            .hasValueSatisfying(v -> assertThat(Bytes.string(v)).isEqualTo("round-5"));
      }
      EngineStats stats = engine.stats();
      assertThat(stats.compactionCount()).isPositive();
      assertThat(stats.compactionBytesRead()).isGreaterThan(stats.compactionBytesWritten());
      assertThat(stats.writeAmplification()).isGreaterThan(0);
    }
  }

  @Test
  void tombstonesArePurgedWhenTheOldestTableIsIncluded() {
    try (LsmEngine engine = LsmEngine.open(options(false))) {
      for (int i = 0; i < 200; i++) {
        engine.put(Bytes.utf8("k" + i), Bytes.utf8("v"));
      }
      engine.flush();
      for (int round = 0; round < 3; round++) {
        for (int i = 0; i < 200; i++) {
          engine.delete(Bytes.utf8("k" + i));
        }
        engine.flush();
      }
      engine.compactNow();
      assertThat(engine.tableCount()).isZero();
      assertThat(engine.scan(Bytes.EMPTY, Bytes.EMPTY, 10)).isEmpty();
    }
  }

  @Test
  void tombstonesSurviveWhenOlderTablesAreNotPartOfTheRun() {
    try (LsmEngine engine = LsmEngine.open(options(false))) {
      // One large old table that will not join the bucket of small tables.
      for (int i = 0; i < 3000; i++) {
        engine.put(Bytes.utf8(String.format("big-%05d", i)), new byte[64]);
      }
      engine.put(Bytes.utf8("victim"), Bytes.utf8("alive"));
      engine.flush();
      for (int round = 0; round < 4; round++) {
        engine.delete(Bytes.utf8("victim"));
        engine.put(Bytes.utf8("small-" + round), Bytes.utf8("x"));
        engine.flush();
      }
      engine.compactNow();
      assertThat(engine.tableCount()).isEqualTo(2);
      assertThat(engine.get(Bytes.utf8("victim"))).isEmpty();
    }
  }

  @Test
  void compactedDataSurvivesRestartAndBackgroundCompactionRuns() throws Exception {
    try (LsmEngine engine = LsmEngine.open(options(true))) {
      writeRounds(engine, 12);
      long deadline = System.currentTimeMillis() + 10_000;
      while (engine.stats().compactionCount() == 0 && System.currentTimeMillis() < deadline) {
        Thread.sleep(20);
      }
      assertThat(engine.stats().compactionCount()).isPositive();
    }
    try (LsmEngine engine = LsmEngine.open(options(false))) {
      List<KeyValue> all = engine.scan(Bytes.EMPTY, Bytes.EMPTY, 10_000);
      assertThat(all).hasSize(500);
      assertThat(all).allSatisfy(kv -> assertThat(Bytes.string(kv.value())).isEqualTo("round-11"));
    }
  }

  @Test
  void closingWhileCompactionIsQueuedIsClean() {
    // Regression test: a compaction queued right before close() used to fail with "engine is
    // closed" and be reported as a background error.
    for (int attempt = 0; attempt < 5; attempt++) {
      LsmEngine engine = LsmEngine.open(options(true));
      writeRounds(engine, 5);
      engine.close();
      try (LsmEngine reopened = LsmEngine.open(options(false))) {
        assertThat(reopened.get(Bytes.utf8("key-0001"))).isPresent();
        reopened.put(Bytes.utf8("still-writable"), Bytes.utf8("yes"));
      }
    }
  }

  @Test
  void readsDuringCompactionNeverFail() throws Exception {
    try (LsmEngine engine = LsmEngine.open(options(false))) {
      writeRounds(engine, 8);
      Thread reader =
          new Thread(
              () -> {
                for (int n = 0; n < 20_000; n++) {
                  engine.get(Bytes.utf8(String.format("key-%04d", n % 500)));
                }
              });
      reader.start();
      engine.compactNow();
      reader.join();
      assertThat(engine.get(Bytes.utf8("key-0001"))).isPresent();
    }
  }
}

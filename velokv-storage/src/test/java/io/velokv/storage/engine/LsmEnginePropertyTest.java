package io.velokv.storage.engine;

import static org.assertj.core.api.Assertions.assertThat;

import io.velokv.storage.common.Bytes;
import io.velokv.storage.compaction.CompactionOptions;
import io.velokv.storage.wal.FsyncPolicy;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.TreeMap;
import java.util.stream.Stream;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import org.junit.jupiter.api.Test;

class LsmEnginePropertyTest {

  // Property: random puts, deletes, CAS, flushes, compactions and restarts always agree with a
  // TreeMap model for get and scan.
  @Property(tries = 25)
  void engineMatchesTreeMapModel(@ForAll long seed) throws IOException {
    Path dir = Files.createTempDirectory("lsm-prop");
    try {
      runModelCheck(dir, new Random(seed), 1500);
    } finally {
      deleteRecursively(dir);
    }
  }

  @Test
  void scanBoundsAndLimit() throws IOException {
    Path dir = Files.createTempDirectory("lsm-scan");
    try (LsmEngine engine = LsmEngine.open(EngineOptions.defaults(dir))) {
      for (String k : List.of("a", "b", "c", "d", "e")) {
        engine.put(Bytes.utf8(k), Bytes.utf8(k.toUpperCase()));
      }
      engine.flush();
      engine.delete(Bytes.utf8("c"));
      List<KeyValue> res = engine.scan(Bytes.utf8("b"), Bytes.utf8("e"), 10);
      assertThat(res).extracting(kv -> Bytes.string(kv.key())).containsExactly("b", "d");
      assertThat(engine.scan(Bytes.EMPTY, Bytes.EMPTY, 2)).hasSize(2);
      assertThat(engine.scan(Bytes.EMPTY, Bytes.EMPTY, 0)).isEmpty();
      assertThat(engine.compareAndSet(Bytes.utf8("a"), Bytes.utf8("A"), Bytes.utf8("A2"))).isTrue();
      assertThat(engine.compareAndSet(Bytes.utf8("a"), Bytes.utf8("A"), Bytes.utf8("A3")))
          .isFalse();
      assertThat(engine.compareAndSet(Bytes.utf8("c"), null, Bytes.utf8("C"))).isTrue();
      assertThat(engine.compareAndSet(Bytes.utf8("c"), null, Bytes.utf8("C"))).isFalse();
      assertThat(engine.compareAndSet(Bytes.utf8("c"), Bytes.utf8("C"), null)).isTrue();
      assertThat(engine.get(Bytes.utf8("c"))).isEmpty();
    } finally {
      deleteRecursively(dir);
    }
  }

  // Runs a random workload against the engine and the model, checking after every step.
  private static void runModelCheck(Path dir, Random rnd, int steps) {
    EngineOptions options =
        EngineOptions.builder(dir)
            .memTableBytes(8 * 1024)
            .fsyncPolicy(new FsyncPolicy.Never())
            .compaction(new CompactionOptions(2, 8, 0.25, 4))
            .backgroundCompaction(false)
            .blockSizeBytes(512)
            .build();
    TreeMap<byte[], byte[]> model = new TreeMap<>(Bytes.COMPARATOR);
    LsmEngine engine = LsmEngine.open(options);
    try {
      for (int step = 0; step < steps; step++) {
        byte[] key = Bytes.utf8("k" + rnd.nextInt(80));
        int op = rnd.nextInt(100);
        if (op < 45) {
          byte[] value = Bytes.utf8("v" + step);
          engine.put(key, value);
          model.put(key, value);
        } else if (op < 60) {
          engine.delete(key);
          model.remove(key);
        } else if (op < 70) {
          byte[] expected = model.get(key);
          byte[] value = Bytes.utf8("cas" + step);
          assertThat(engine.compareAndSet(key, expected, value)).isTrue();
          model.put(key, value);
        } else if (op < 85) {
          Optional<byte[]> got = engine.get(key);
          assertThat(got.orElse(null)).isEqualTo(model.get(key));
        } else if (op < 92) {
          checkScan(engine, model, rnd);
        } else if (op < 96) {
          engine.compactNow();
        } else if (op < 98) {
          engine.flush();
        } else {
          engine.close();
          engine = LsmEngine.open(options);
        }
      }
      checkScan(engine, model, rnd);
    } finally {
      engine.close();
    }
  }

  // Compares a random range scan with the model.
  private static void checkScan(LsmEngine engine, TreeMap<byte[], byte[]> model, Random rnd) {
    byte[] start = Bytes.utf8("k" + rnd.nextInt(80));
    byte[] end = rnd.nextBoolean() ? Bytes.EMPTY : Bytes.utf8("k" + rnd.nextInt(80));
    int limit = 1 + rnd.nextInt(50);
    List<String> expected = new ArrayList<>();
    Map<byte[], byte[]> range =
        end.length == 0 || Bytes.compare(start, end) >= 0
            ? (end.length == 0 ? model.tailMap(start, true) : Map.of())
            : model.subMap(start, true, end, false);
    for (Map.Entry<byte[], byte[]> e : range.entrySet()) {
      if (expected.size() == limit) {
        break;
      }
      expected.add(Bytes.string(e.getKey()) + "=" + Bytes.string(e.getValue()));
    }
    List<String> actual = new ArrayList<>();
    for (KeyValue kv : engine.scan(start, end, limit)) {
      actual.add(Bytes.string(kv.key()) + "=" + Bytes.string(kv.value()));
    }
    assertThat(actual).isEqualTo(expected);
  }

  // Deletes a directory tree.
  private static void deleteRecursively(Path dir) throws IOException {
    try (Stream<Path> walk = Files.walk(dir)) {
      for (Path p : walk.sorted(Comparator.reverseOrder()).toList()) {
        Files.deleteIfExists(p);
      }
    }
  }
}

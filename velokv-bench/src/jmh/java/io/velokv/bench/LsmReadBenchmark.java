package io.velokv.bench;

import io.velokv.storage.engine.EngineOptions;
import io.velokv.storage.engine.LsmEngine;
import io.velokv.storage.wal.FsyncPolicy;
import java.nio.file.Path;
import java.util.Optional;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Threads;

// Single-node read throughput on 4 threads over 500,000 keys with 100-byte values, most of them in
// SSTables (read path: memtable, Bloom filters, sparse index, block cache). "miss" looks up keys
// that do not exist, which Bloom filters answer without touching data blocks.
@State(Scope.Benchmark)
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.SECONDS)
@Threads(4)
public class LsmReadBenchmark {

  static final int KEYS = 500_000;

  private Path dir;
  private LsmEngine engine;

  // Loads the engine and flushes it so reads hit SSTables.
  @Setup
  public void setup() {
    dir = BenchSupport.tempDir("lsm-read");
    engine =
        LsmEngine.open(EngineOptions.builder(dir).fsyncPolicy(new FsyncPolicy.Never()).build());
    byte[] value = new byte[100];
    for (int i = 0; i < KEYS; i++) {
      engine.put(BenchSupport.key(i), value);
    }
    engine.flush();
    engine.compactNow();
  }

  // Measures a lookup of an existing key.
  @Benchmark
  public Optional<byte[]> hit() {
    return engine.get(BenchSupport.key(ThreadLocalRandom.current().nextInt(KEYS)));
  }

  // Measures a lookup of a key that does not exist.
  @Benchmark
  public Optional<byte[]> miss() {
    return engine.get(BenchSupport.key(KEYS + ThreadLocalRandom.current().nextInt(KEYS)));
  }

  // Closes the engine and deletes the temp folder.
  @TearDown
  public void tearDown() {
    engine.close();
    BenchSupport.delete(dir);
  }
}

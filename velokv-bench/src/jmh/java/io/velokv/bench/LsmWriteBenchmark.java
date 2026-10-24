package io.velokv.bench;

import io.velokv.storage.engine.EngineOptions;
import io.velokv.storage.engine.LsmEngine;
import io.velokv.storage.wal.FsyncPolicy;
import java.nio.file.Path;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;

// Single-node write throughput: put() with 100-byte values, WAL on, flushes and compaction running
// in the background. fsync is the group-commit interval policy (5 ms) by default; "never" shows the
// cost of the write path without fsync.
@State(Scope.Benchmark)
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.SECONDS)
public class LsmWriteBenchmark {

  @Param({"interval:5", "never"})
  public String fsync;

  private Path dir;
  private LsmEngine engine;
  private final AtomicLong counter = new AtomicLong();
  private final byte[] value = new byte[100];

  // Creates a fresh engine in a temp folder before measurement.
  @Setup
  public void setup() {
    dir = BenchSupport.tempDir("lsm-write");
    FsyncPolicy policy =
        fsync.equals("never") ? new FsyncPolicy.Never() : new FsyncPolicy.EveryInterval(5);
    engine = LsmEngine.open(EngineOptions.builder(dir).fsyncPolicy(policy).build());
    new Random(1).nextBytes(value);
  }

  // Measures one put of a new key.
  @Benchmark
  public void put() {
    engine.put(BenchSupport.key(counter.incrementAndGet()), value);
  }

  // Closes the engine and deletes the temp folder after measurement.
  @TearDown
  public void tearDown() {
    engine.close();
    BenchSupport.delete(dir);
  }
}

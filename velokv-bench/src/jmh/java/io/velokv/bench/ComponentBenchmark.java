package io.velokv.bench;

import io.velokv.storage.bloom.BloomFilter;
import io.velokv.storage.memtable.SkipList;
import io.velokv.storage.wal.FsyncPolicy;
import io.velokv.storage.wal.RecordType;
import io.velokv.storage.wal.WalOptions;
import io.velokv.storage.wal.WalRecord;
import io.velokv.storage.wal.WriteAheadLog;
import java.nio.file.Path;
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

// Costs of individual building blocks: WAL append (no fsync), skip-list insert and lookup, and
// Bloom filter probes.
@State(Scope.Benchmark)
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.SECONDS)
public class ComponentBenchmark {

  private Path dir;
  private WriteAheadLog wal;
  private SkipList<byte[]> skipList;
  private BloomFilter bloom;
  private long seq;
  private final byte[] value = new byte[100];

  // Opens a WAL, fills a skip list with 1M keys, and builds a Bloom filter for 1M keys.
  @Setup
  public void setup() {
    dir = BenchSupport.tempDir("components");
    wal = WriteAheadLog.open(new WalOptions(dir, 64L * 1024 * 1024, new FsyncPolicy.Never()), 1);
    skipList = new SkipList<>();
    bloom = BloomFilter.create(1_000_000, 0.01);
    for (int i = 0; i < 1_000_000; i++) {
      skipList.put(BenchSupport.key(i), value);
      bloom.add(BenchSupport.key(i));
    }
  }

  // Measures one WAL append without fsync.
  @Benchmark
  public void walAppend() {
    wal.append(new WalRecord(++seq, RecordType.PUT, BenchSupport.key(seq), value));
  }

  // Measures one skip-list lookup among 1M keys.
  @Benchmark
  public byte[] skipListGet() {
    return skipList.get(BenchSupport.key(ThreadLocalRandom.current().nextInt(1_000_000)));
  }

  // Measures one Bloom filter probe for an absent key.
  @Benchmark
  public boolean bloomProbe() {
    return bloom.mightContain(
        BenchSupport.key(2_000_000 + ThreadLocalRandom.current().nextInt(1_000_000)));
  }

  // Closes the WAL and deletes the temp folder.
  @TearDown
  public void tearDown() {
    wal.close();
    BenchSupport.delete(dir);
  }
}

package io.velokv.storage.sstable;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.velokv.storage.common.Bytes;
import io.velokv.storage.common.CorruptionException;
import io.velokv.storage.common.Entry;
import io.velokv.storage.common.KeyEntry;
import io.velokv.storage.engine.LookupResult;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class SSTableTest {

  @TempDir Path dir;

  // Formats key number i so that numeric and byte order agree.
  private static byte[] key(int i) {
    return Bytes.utf8(String.format("key-%06d", i));
  }

  // Writes keys 0, 2, 4, ... (even numbers) with every 10th one as a tombstone.
  private SSTableMetadata writeEvenKeys(int count) {
    try (SSTableWriter w = SSTableWriter.create(dir, 1, count, 4096, 0.01)) {
      for (int i = 0; i < count * 2; i += 2) {
        Entry e = i % 20 == 0 ? Entry.TOMBSTONE : new Entry.Value(Bytes.utf8("value-" + i));
        w.add(key(i), e);
      }
      return w.finish(99);
    }
  }

  @Test
  void roundTripPointLookups() {
    SSTableMetadata meta = writeEvenKeys(50_000);
    assertThat(meta.entryCount()).isEqualTo(50_000);
    assertThat(meta.tombstoneCount()).isEqualTo(5_000);
    assertThat(meta.maxSequence()).isEqualTo(99);
    try (SSTableReader r = SSTableReader.open(dir.resolve(meta.fileName()))) {
      assertThat(r.blockCount()).isGreaterThan(100);
      assertThat(r.metadata().fileSize()).isEqualTo(meta.fileSize());
      for (int i = 0; i < 100_000; i += 2) {
        LookupResult res = r.get(key(i));
        if (i % 20 == 0) {
          assertThat(res).isEqualTo(LookupResult.Deleted.INSTANCE);
        } else {
          assertThat(((LookupResult.Found) res).value()).isEqualTo(Bytes.utf8("value-" + i));
        }
        assertThat(r.get(key(i + 1))).isEqualTo(LookupResult.Absent.INSTANCE);
      }
      assertThat(r.get(Bytes.utf8("a"))).isEqualTo(LookupResult.Absent.INSTANCE);
      assertThat(r.get(Bytes.utf8("z"))).isEqualTo(LookupResult.Absent.INSTANCE);
    }
  }

  @Test
  void rangeScansStartAndEndInsideBlocks() {
    SSTableMetadata meta = writeEvenKeys(10_000);
    try (SSTableReader r = SSTableReader.open(dir.resolve(meta.fileName()))) {
      List<KeyEntry> out = new ArrayList<>();
      r.iterator(key(1001), key(1011)).forEachRemaining(out::add);
      assertThat(out)
          .extracting(e -> Bytes.string(e.key()))
          .containsExactly("key-001002", "key-001004", "key-001006", "key-001008", "key-001010");
      List<KeyEntry> all = new ArrayList<>();
      r.iterator(Bytes.EMPTY, Bytes.EMPTY).forEachRemaining(all::add);
      assertThat(all).hasSize(10_000);
      List<KeyEntry> none = new ArrayList<>();
      r.iterator(Bytes.utf8("zzz"), Bytes.EMPTY).forEachRemaining(none::add);
      assertThat(none).isEmpty();
      assertThat(r.iterator(Bytes.utf8("zzz"), Bytes.EMPTY).hasNext()).isFalse();
    }
  }

  @Test
  void largeValuesGetTheirOwnBlocks() {
    byte[] big = new byte[100_000];
    try (SSTableWriter w = SSTableWriter.create(dir, 3, 3, 4096, 0.01)) {
      w.add(key(1), new Entry.Value(big));
      w.add(key(2), new Entry.Value(Bytes.utf8("small")));
      SSTableMetadata m = w.finish(1);
      try (SSTableReader r = SSTableReader.open(dir.resolve(m.fileName()))) {
        assertThat(((LookupResult.Found) r.get(key(1))).value()).hasSize(100_000);
        assertThat(r.blockCount()).isEqualTo(2);
      }
    }
  }

  @Test
  void flippedByteInDataBlockIsDetected() throws IOException {
    SSTableMetadata meta = writeEvenKeys(1000);
    Path file = dir.resolve(meta.fileName());
    try (RandomAccessFile f = new RandomAccessFile(file.toFile(), "rw")) {
      f.seek(100);
      int b = f.read();
      f.seek(100);
      f.write(~b);
    }
    try (SSTableReader r = SSTableReader.open(file)) {
      assertThatThrownBy(() -> r.get(key(2))).isInstanceOf(CorruptionException.class);
    }
  }

  @Test
  void wrongMagicAndTinyFilesAreRejected() throws IOException {
    SSTableMetadata meta = writeEvenKeys(10);
    Path file = dir.resolve(meta.fileName());
    long size = Files.size(file);
    try (RandomAccessFile f = new RandomAccessFile(file.toFile(), "rw")) {
      f.seek(size - 1);
      f.write(0x00);
    }
    assertThatThrownBy(() -> SSTableReader.open(file)).isInstanceOf(CorruptionException.class);
    Path tiny = dir.resolve("tiny.sst");
    Files.write(tiny, new byte[10]);
    assertThatThrownBy(() -> SSTableReader.open(tiny)).isInstanceOf(CorruptionException.class);
    assertThatThrownBy(() -> Footer.decode(new byte[3])).isInstanceOf(CorruptionException.class);
  }

  @Test
  void writerRejectsUnsortedKeysAndEmptyTablesAndCleansUp() throws IOException {
    SSTableWriter w = SSTableWriter.create(dir, 7, 10, 4096, 0.01);
    w.add(key(5), new Entry.Value(Bytes.utf8("v")));
    assertThatThrownBy(() -> w.add(key(4), Entry.TOMBSTONE))
        .isInstanceOf(IllegalArgumentException.class);
    w.close();
    SSTableWriter empty = SSTableWriter.create(dir, 8, 10, 4096, 0.01);
    assertThatThrownBy(() -> empty.finish(1)).isInstanceOf(IllegalStateException.class);
    try (Stream<Path> files = Files.list(dir)) {
      assertThat(files.toList()).isEmpty();
    }
  }

  @Test
  void blockBuilderRejectsDuplicateKeys() {
    BlockBuilder b = new BlockBuilder(4096);
    b.add(key(1), Entry.TOMBSTONE);
    assertThatThrownBy(() -> b.add(key(1), Entry.TOMBSTONE))
        .isInstanceOf(IllegalArgumentException.class);
    BlockReader reader = BlockReader.parse(b.finish());
    assertThat(reader.size()).isEqualTo(1);
    assertThat(reader.get(key(1))).isEqualTo(Entry.TOMBSTONE);
    assertThat(reader.get(key(2))).isNull();
    assertThat(reader.memoryBytes()).isPositive();
  }
}

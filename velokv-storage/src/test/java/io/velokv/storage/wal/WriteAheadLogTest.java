package io.velokv.storage.wal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.velokv.storage.common.Bytes;
import io.velokv.storage.common.CorruptionException;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class WriteAheadLogTest {

  @TempDir Path dir;

  // Builds options with a small segment size so rotation happens quickly.
  private WalOptions options(long segmentBytes, FsyncPolicy policy) {
    return new WalOptions(dir, segmentBytes, policy);
  }

  // Creates a PUT record with a recognizable key and value.
  private static WalRecord put(long seq) {
    return new WalRecord(seq, RecordType.PUT, Bytes.utf8("key-" + seq), Bytes.utf8("value-" + seq));
  }

  // Replays the log at dir into a list.
  private List<WalRecord> replayAll(WalOptions options) {
    List<WalRecord> out = new ArrayList<>();
    try (WriteAheadLog wal = WriteAheadLog.open(options, 1)) {
      wal.replay(out::add);
    }
    return out;
  }

  @Test
  void recordEncodeDecodeRoundTrip() {
    WalRecord r = new WalRecord(42, RecordType.DELETE, Bytes.utf8("k"), new byte[0]);
    ByteBuffer buf = r.encode();
    assertThat(buf.remaining()).isEqualTo(r.encodedSize());
    byte[] payload = new byte[buf.getInt()];
    buf.getInt();
    buf.get(payload);
    WalRecord back = WalRecord.decodePayload(payload);
    assertThat(back.sequence()).isEqualTo(42);
    assertThat(back.type()).isEqualTo(RecordType.DELETE);
    assertThat(back.key()).isEqualTo(Bytes.utf8("k"));
  }

  @Test
  void decodeRejectsBadLengths() {
    byte[] payload = ByteBuffer.allocate(13).put((byte) 1).putLong(1).putInt(99).array();
    assertThatThrownBy(() -> WalRecord.decodePayload(payload))
        .isInstanceOf(CorruptionException.class);
  }

  @Test
  void appendsAndReplaysTenThousandRecordsAcrossSegments() {
    WalOptions opts = options(64 * 1024, new FsyncPolicy.Never());
    try (WriteAheadLog wal = WriteAheadLog.open(opts, 1)) {
      for (long i = 1; i <= 10_000; i++) {
        wal.append(put(i));
      }
      assertThat(wal.segmentCount()).isGreaterThan(1);
    }
    List<WalRecord> records = replayAll(opts);
    assertThat(records).hasSize(10_000);
    for (int i = 0; i < records.size(); i++) {
      assertThat(records.get(i).sequence()).isEqualTo(i + 1);
      assertThat(records.get(i).value()).isEqualTo(Bytes.utf8("value-" + (i + 1)));
    }
  }

  @Test
  void tornTailIsTruncatedAndCompleteRecordsSurvive() throws IOException {
    WalOptions opts = options(1 << 20, new FsyncPolicy.Always());
    try (WriteAheadLog wal = WriteAheadLog.open(opts, 1)) {
      for (long i = 1; i <= 100; i++) {
        wal.append(put(i));
      }
    }
    Path segment = onlySegment();
    long fullSize = Files.size(segment);
    try (RandomAccessFile f = new RandomAccessFile(segment.toFile(), "rw")) {
      f.setLength(fullSize - 3);
    }
    List<WalRecord> records = replayAll(opts);
    assertThat(records).hasSize(99);
    assertThat(Files.size(segment)).isLessThan(fullSize - 3);
    // New appends after recovery land after the last good record.
    try (WriteAheadLog wal = WriteAheadLog.open(opts, 1)) {
      wal.replay(r -> {});
      wal.append(put(100));
    }
    assertThat(replayAll(opts)).hasSize(100);
  }

  @Test
  void flippedByteInLastSegmentStopsReplayAtThatRecord() throws IOException {
    WalOptions opts = options(1 << 20, new FsyncPolicy.Never());
    try (WriteAheadLog wal = WriteAheadLog.open(opts, 1)) {
      for (long i = 1; i <= 10; i++) {
        wal.append(put(i));
      }
    }
    Path segment = onlySegment();
    int recordSize = put(1).encodedSize();
    flipByte(segment, recordSize * 5L + 12);
    assertThat(replayAll(opts)).hasSize(5);
  }

  @Test
  void corruptionInOlderSegmentIsReported() throws IOException {
    WalOptions opts = options(2048, new FsyncPolicy.Never());
    try (WriteAheadLog wal = WriteAheadLog.open(opts, 1)) {
      for (long i = 1; i <= 500; i++) {
        wal.append(put(i));
      }
    }
    Path first = segments().get(0);
    flipByte(first, 20);
    assertThatThrownBy(() -> replayAll(opts)).isInstanceOf(CorruptionException.class);
  }

  @Test
  void deleteSegmentsBeforeRemovesOnlyFullyCoveredSegments() {
    WalOptions opts = options(1 << 20, new FsyncPolicy.EveryInterval(1));
    try (WriteAheadLog wal = WriteAheadLog.open(opts, 1)) {
      for (long i = 1; i <= 10; i++) {
        wal.append(put(i));
      }
      wal.rotate(11);
      for (long i = 11; i <= 20; i++) {
        wal.append(put(i));
      }
      wal.rotate(21);
      wal.append(put(21));
      wal.deleteSegmentsBefore(15);
      assertThat(wal.segmentCount()).isEqualTo(2);
      wal.deleteSegmentsBefore(21);
      assertThat(wal.segmentCount()).isEqualTo(1);
      wal.sync();
    }
    assertThat(replayAll(opts)).extracting(WalRecord::sequence).containsExactly(21L);
  }

  @Test
  void rotateOnEmptySegmentWithSameNameIsNoOp() {
    WalOptions opts = options(1 << 20, new FsyncPolicy.Never());
    try (WriteAheadLog wal = WriteAheadLog.open(opts, 7)) {
      wal.rotate(7);
      assertThat(wal.segmentCount()).isEqualTo(1);
    }
  }

  @Test
  void appendAfterCloseFails() {
    WriteAheadLog wal = WriteAheadLog.open(options(1 << 20, new FsyncPolicy.Never()), 1);
    wal.close();
    wal.close();
    assertThatThrownBy(() -> wal.append(put(1))).isInstanceOf(IllegalStateException.class);
  }

  @Test
  void fsyncPolicyParsing() {
    assertThat(FsyncPolicy.parse("always")).isInstanceOf(FsyncPolicy.Always.class);
    assertThat(FsyncPolicy.parse("NEVER")).isInstanceOf(FsyncPolicy.Never.class);
    assertThat(FsyncPolicy.parse("interval:7")).isEqualTo(new FsyncPolicy.EveryInterval(7));
    assertThatThrownBy(() -> FsyncPolicy.parse("sometimes"))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new FsyncPolicy.EveryInterval(0))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new WalOptions(dir, 10, new FsyncPolicy.Never()))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> RecordType.fromCode((byte) 9))
        .isInstanceOf(IllegalArgumentException.class);
  }

  // Inverts one byte of a file at the given offset.
  private static void flipByte(Path file, long offset) throws IOException {
    try (RandomAccessFile f = new RandomAccessFile(file.toFile(), "rw")) {
      f.seek(offset);
      int b = f.read();
      f.seek(offset);
      f.write(~b);
    }
  }

  // Returns the WAL segment files in name order.
  private List<Path> segments() throws IOException {
    try (Stream<Path> s = Files.list(dir)) {
      return s.filter(p -> p.toString().endsWith(".wal")).sorted().toList();
    }
  }

  // Returns the single WAL segment file.
  private Path onlySegment() throws IOException {
    List<Path> all = segments();
    assertThat(all).hasSize(1);
    return all.get(0);
  }
}

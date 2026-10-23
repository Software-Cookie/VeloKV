package io.velokv.raft.log;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.velokv.raft.log.HardStateStore.HardState;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class RaftLogTest {

  @TempDir Path dir;

  // Creates count command entries starting at index from with the given term.
  private static List<LogEntry> entries(long from, int count, long term) {
    List<LogEntry> out = new ArrayList<>();
    for (int i = 0; i < count; i++) {
      long idx = from + i;
      out.add(
          new LogEntry(
              idx, term, LogEntry.Type.COMMAND, ("cmd" + idx).getBytes(StandardCharsets.UTF_8)));
    }
    return out;
  }

  @Test
  void appendReadTruncateAndTermSearch() {
    RaftLog log = RaftLog.inMemory();
    assertThat(log.lastIndex()).isZero();
    assertThat(log.lastTerm()).isZero();
    assertThat(log.termAt(0)).isZero();
    log.append(entries(1, 3, 1));
    log.append(entries(4, 3, 2));
    assertThat(log.lastIndex()).isEqualTo(6);
    assertThat(log.lastTerm()).isEqualTo(2);
    assertThat(log.lastIndexOfTerm(1)).isEqualTo(3);
    assertThat(log.lastIndexOfTerm(5)).isZero();
    assertThat(log.firstIndexOfTerm(6)).isEqualTo(4);
    assertThat(log.firstIndexOfTerm(2)).isEqualTo(1);
    assertThat(log.entriesFrom(2, 3, Long.MAX_VALUE))
        .extracting(LogEntry::index)
        .containsExactly(2L, 3L, 4L);
    assertThat(log.entriesFrom(1, 100, 1)).hasSize(1);
    log.truncateFrom(5);
    assertThat(log.lastIndex()).isEqualTo(4);
    log.truncateFrom(10);
    assertThat(log.lastIndex()).isEqualTo(4);
    assertThatThrownBy(() -> log.append(entries(9, 1, 3)))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> log.entry(99)).isInstanceOf(IndexOutOfBoundsException.class);
    log.append(List.of());
  }

  @Test
  void compactionAndResetKeepBoundaryTerm() {
    RaftLog log = RaftLog.inMemory();
    log.append(entries(1, 10, 1));
    log.compactUpTo(6, 1);
    assertThat(log.firstIndex()).isEqualTo(7);
    assertThat(log.snapshotIndex()).isEqualTo(6);
    assertThat(log.termAt(6)).isEqualTo(1);
    assertThat(log.hasTermAt(5)).isFalse();
    assertThat(log.hasTermAt(6)).isTrue();
    assertThat(log.lastIndexOfTerm(1)).isEqualTo(10);
    assertThatThrownBy(() -> log.truncateFrom(3)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> log.compactUpTo(50, 1)).isInstanceOf(IllegalArgumentException.class);
    log.compactUpTo(2, 1);
    log.resetTo(100, 7);
    assertThat(log.lastIndex()).isEqualTo(100);
    assertThat(log.lastTerm()).isEqualTo(7);
    assertThat(log.lastIndexOfTerm(7)).isEqualTo(100);
  }

  @Test
  void fileBackedLogSurvivesReopenIncludingTruncateAndCompaction() {
    try (RaftLog log = RaftLog.open(dir, true)) {
      log.append(entries(1, 5, 1));
      log.truncateFrom(4);
      log.append(entries(4, 4, 2));
    }
    try (RaftLog log = RaftLog.open(dir, true)) {
      assertThat(log.lastIndex()).isEqualTo(7);
      assertThat(log.termAt(3)).isEqualTo(1);
      assertThat(log.termAt(4)).isEqualTo(2);
      log.compactUpTo(5, 2);
      log.append(entries(8, 1, 3));
    }
    try (RaftLog log = RaftLog.open(dir, false)) {
      assertThat(log.snapshotIndex()).isEqualTo(5);
      assertThat(log.firstIndex()).isEqualTo(6);
      assertThat(log.lastIndex()).isEqualTo(8);
      assertThat(new String(log.entry(8).data(), StandardCharsets.UTF_8)).isEqualTo("cmd8");
      log.resetTo(20, 4);
    }
    try (RaftLog log = RaftLog.open(dir, false)) {
      assertThat(log.lastIndex()).isEqualTo(20);
      assertThat(log.lastTerm()).isEqualTo(4);
    }
  }

  @Test
  void tornTailIsDroppedOnReopen() throws IOException {
    try (RaftLog log = RaftLog.open(dir, true)) {
      log.append(entries(1, 5, 1));
    }
    Path file = dir.resolve("raft.log");
    try (RandomAccessFile f = new RandomAccessFile(file.toFile(), "rw")) {
      f.setLength(f.length() - 3);
    }
    try (RaftLog log = RaftLog.open(dir, true)) {
      assertThat(log.lastIndex()).isEqualTo(4);
      log.append(entries(5, 1, 2));
    }
    try (RaftLog log = RaftLog.open(dir, true)) {
      assertThat(log.lastIndex()).isEqualTo(5);
      assertThat(log.termAt(5)).isEqualTo(2);
    }
  }

  @Test
  void hardStateIsDurableAndChecksummed() throws IOException {
    HardStateStore store = HardStateStore.open(dir, true);
    assertThat(store.load()).isEqualTo(HardState.INITIAL);
    store.save(new HardState(7, "n2"));
    assertThat(HardStateStore.open(dir, true).load()).isEqualTo(new HardState(7, "n2"));
    store.save(new HardState(8, null));
    assertThat(HardStateStore.open(dir, false).load()).isEqualTo(new HardState(8, null));
    byte[] bytes = Files.readAllBytes(dir.resolve("raft.state"));
    bytes[2] ^= 0x7F;
    Files.write(dir.resolve("raft.state"), bytes);
    assertThatThrownBy(() -> HardStateStore.open(dir, true))
        .isInstanceOf(IllegalStateException.class);
    HardStateStore mem = HardStateStore.inMemory();
    mem.save(new HardState(3, "n1"));
    assertThat(mem.load().term()).isEqualTo(3);
  }
}

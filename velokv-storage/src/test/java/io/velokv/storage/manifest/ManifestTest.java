package io.velokv.storage.manifest;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.velokv.storage.common.Bytes;
import io.velokv.storage.common.CorruptionException;
import io.velokv.storage.sstable.SSTableMetadata;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ManifestTest {

  @TempDir Path dir;

  // Creates metadata for a fake table with the given id.
  private static SSTableMetadata table(long id) {
    return new SSTableMetadata(id, 100 * id, 10, 1, Bytes.utf8("a"), Bytes.utf8("z"), id);
  }

  @Test
  void freshDirectoryStartsEmpty() {
    try (Manifest m = Manifest.recover(dir)) {
      assertThat(m.liveTables()).isEmpty();
      assertThat(m.nextFileId()).isEqualTo(1);
      assertThat(m.nextFileId()).isEqualTo(2);
    }
  }

  @Test
  void recoversAfterManyEditsAndKeepsFileIdsUnique() {
    try (Manifest m = Manifest.recover(dir)) {
      for (int i = 0; i < 20; i++) {
        long id = m.nextFileId();
        m.logEdit(List.of(table(id)), List.of());
      }
      m.logEdit(List.of(table(m.nextFileId())), List.of(1L, 2L, 3L));
    }
    try (Manifest m = Manifest.recover(dir)) {
      assertThat(m.liveTables()).hasSize(18);
      assertThat(m.liveTables()).extracting(SSTableMetadata::fileId).doesNotContain(1L, 2L, 3L);
      assertThat(m.nextFileId()).isEqualTo(22);
    }
  }

  @Test
  void tornTailIsIgnored() throws IOException {
    try (Manifest m = Manifest.recover(dir)) {
      m.logEdit(List.of(table(m.nextFileId())), List.of());
      m.logEdit(List.of(table(m.nextFileId())), List.of());
    }
    String name = Files.readString(dir.resolve(Manifest.CURRENT), StandardCharsets.UTF_8).trim();
    Path file = dir.resolve(name);
    try (RandomAccessFile f = new RandomAccessFile(file.toFile(), "rw")) {
      f.setLength(f.length() - 5);
    }
    try (Manifest m = Manifest.recover(dir)) {
      assertThat(m.liveTables()).hasSize(1);
    }
  }

  @Test
  void eachOpenSwitchesToAFreshManifestFile() throws IOException {
    long first;
    try (Manifest m = Manifest.recover(dir)) {
      first = m.manifestNumber();
      m.logEdit(List.of(table(m.nextFileId())), List.of());
    }
    try (Manifest m = Manifest.recover(dir)) {
      assertThat(m.manifestNumber()).isEqualTo(first + 1);
      assertThat(m.liveTables()).hasSize(1);
    }
    try (var files = Files.list(dir)) {
      assertThat(files.filter(p -> p.getFileName().toString().startsWith("MANIFEST-"))).hasSize(1);
    }
  }

  @Test
  void editCodecRejectsBadCounts() {
    VersionEdit edit = new VersionEdit(List.of(table(4)), List.of(9L), 10);
    VersionEdit back = VersionEdit.decode(edit.encode());
    assertThat(back.removed()).containsExactly(9L);
    assertThat(back.nextFileId()).isEqualTo(10);
    byte[] bad = edit.encode();
    bad[bad.length - 9] = 5;
    assertThatThrownBy(() -> VersionEdit.decode(bad)).isInstanceOf(CorruptionException.class);
  }
}

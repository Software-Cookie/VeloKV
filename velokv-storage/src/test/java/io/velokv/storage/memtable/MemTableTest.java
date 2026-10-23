package io.velokv.storage.memtable;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.velokv.storage.common.Bytes;
import io.velokv.storage.common.Entry;
import io.velokv.storage.common.KeyEntry;
import io.velokv.storage.engine.LookupResult;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class MemTableTest {

  @Test
  void tracksValuesTombstonesAndSequences() {
    MemTable m = new MemTable();
    assertThat(m.isEmpty()).isTrue();
    assertThat(m.get(Bytes.utf8("a"))).isEqualTo(LookupResult.Absent.INSTANCE);
    m.put(5, Bytes.utf8("a"), Bytes.utf8("1"));
    m.put(6, Bytes.utf8("b"), Bytes.utf8("2"));
    m.delete(7, Bytes.utf8("a"));
    assertThat(m.get(Bytes.utf8("a"))).isEqualTo(LookupResult.Deleted.INSTANCE);
    assertThat(m.get(Bytes.utf8("b"))).isInstanceOf(LookupResult.Found.class);
    assertThat(m.minSequence()).isEqualTo(5);
    assertThat(m.maxSequence()).isEqualTo(7);
    assertThat(m.size()).isEqualTo(2);
    assertThat(m.approximateBytes()).isGreaterThan(3L * MemTable.ENTRY_OVERHEAD_BYTES);
  }

  @Test
  void iteratorIncludesTombstones() {
    MemTable m = new MemTable();
    m.put(1, Bytes.utf8("a"), Bytes.utf8("1"));
    m.delete(2, Bytes.utf8("b"));
    List<KeyEntry> out = new ArrayList<>();
    m.iterator(Bytes.EMPTY, Bytes.EMPTY).forEachRemaining(out::add);
    assertThat(out).hasSize(2);
    assertThat(out.get(1).entry()).isEqualTo(Entry.TOMBSTONE);
    assertThat(out.get(0).entry().size()).isEqualTo(1);
  }

  @Test
  void frozenMemTableRejectsWrites() {
    MemTable m = new MemTable();
    m.freeze();
    assertThatThrownBy(() -> m.put(1, Bytes.utf8("a"), Bytes.utf8("1")))
        .isInstanceOf(IllegalStateException.class);
  }
}

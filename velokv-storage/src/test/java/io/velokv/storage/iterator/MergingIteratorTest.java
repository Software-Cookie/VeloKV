package io.velokv.storage.iterator;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.velokv.storage.common.Bytes;
import io.velokv.storage.common.Entry;
import io.velokv.storage.common.KeyEntry;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.TreeMap;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.constraints.IntRange;
import net.jqwik.api.constraints.Size;
import org.junit.jupiter.api.Test;

class MergingIteratorTest {

  // Builds a sorted source from "key=value" strings; a value of "~" means tombstone.
  private static KvIterator source(String... pairs) {
    List<KeyEntry> entries = new ArrayList<>();
    for (String p : pairs) {
      String[] kv = p.split("=");
      Entry e = kv[1].equals("~") ? Entry.TOMBSTONE : new Entry.Value(Bytes.utf8(kv[1]));
      entries.add(new KeyEntry(Bytes.utf8(kv[0]), e));
    }
    return KvIterator.of(entries.iterator());
  }

  // Drains an iterator into "key=value" strings.
  private static List<String> drain(KvIterator it) {
    List<String> out = new ArrayList<>();
    while (it.isValid()) {
      String v = it.entry() instanceof Entry.Value val ? Bytes.string(val.bytes()) : "~";
      out.add(Bytes.string(it.key()) + "=" + v);
      it.next();
    }
    return out;
  }

  @Test
  void newestSourceWinsForDuplicateKeys() {
    KvIterator merged =
        new MergingIterator(
            List.of(
                source("b=new", "d=~"), source("a=1", "b=old", "c=3"), source("b=oldest", "d=4")));
    assertThat(drain(merged)).containsExactly("a=1", "b=new", "c=3", "d=~");
  }

  @Test
  void tombstoneFilterHidesDeletes() {
    KvIterator merged =
        new TombstoneFilteringIterator(
            new MergingIterator(List.of(source("a=~", "c=~"), source("a=1", "b=2", "c=3"))));
    assertThat(drain(merged)).containsExactly("b=2");
  }

  @Test
  void emptySourcesAndExhaustion() {
    KvIterator merged = new MergingIterator(List.of(source(), source()));
    assertThat(merged.isValid()).isFalse();
    assertThatThrownBy(merged::key).isInstanceOf(NoSuchElementException.class);
    assertThatThrownBy(merged::next).isInstanceOf(NoSuchElementException.class);
    KvIterator plain = source();
    assertThatThrownBy(plain::entry).isInstanceOf(NoSuchElementException.class);
    assertThat(new MergingIterator(List.of()).isValid()).isFalse();
  }

  // Property: merging k random sources equals applying them oldest-to-newest to a TreeMap.
  @Property(tries = 200)
  void matchesTreeMapMerge(
      @ForAll @Size(min = 1, max = 6)
          List<@Size(max = 40) List<@IntRange(max = 60) Integer>> runs) {
    List<KvIterator> sources = new ArrayList<>();
    TreeMap<byte[], String> model = new TreeMap<>(Bytes.COMPARATOR);
    for (int s = runs.size() - 1; s >= 0; s--) {
      TreeMap<byte[], String> run = new TreeMap<>(Bytes.COMPARATOR);
      for (int k : runs.get(s)) {
        run.put(Bytes.utf8(String.format("%03d", k)), "s" + s);
      }
      model.putAll(run);
    }
    for (int s = 0; s < runs.size(); s++) {
      List<KeyEntry> entries = new ArrayList<>();
      TreeMap<byte[], String> run = new TreeMap<>(Bytes.COMPARATOR);
      for (int k : runs.get(s)) {
        run.put(Bytes.utf8(String.format("%03d", k)), "s" + s);
      }
      for (Map.Entry<byte[], String> e : run.entrySet()) {
        entries.add(new KeyEntry(e.getKey(), new Entry.Value(Bytes.utf8(e.getValue()))));
      }
      sources.add(KvIterator.of(entries.iterator()));
    }
    List<String> expected = new ArrayList<>();
    model.forEach((k, v) -> expected.add(Bytes.string(k) + "=" + v));
    assertThat(drain(new MergingIterator(sources))).isEqualTo(expected);
  }
}

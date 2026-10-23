package io.velokv.storage.memtable;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.velokv.storage.common.Bytes;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.TreeMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.constraints.Size;
import org.junit.jupiter.api.Test;

class SkipListTest {

  // Collects the keys of an iterator as strings.
  private static List<String> keys(Iterator<Map.Entry<byte[], String>> it) {
    List<String> out = new ArrayList<>();
    it.forEachRemaining(e -> out.add(Bytes.string(e.getKey())));
    return out;
  }

  @Test
  void emptyListHasNothing() {
    SkipList<String> list = new SkipList<>();
    assertThat(list.get(Bytes.utf8("a"))).isNull();
    assertThat(list.size()).isZero();
    assertThat(list.iterator().hasNext()).isFalse();
    assertThatThrownBy(() -> list.iterator().next()).isInstanceOf(NoSuchElementException.class);
  }

  @Test
  void putGetAndOverwrite() {
    SkipList<String> list = new SkipList<>();
    assertThat(list.put(Bytes.utf8("k"), "v1")).isNull();
    assertThat(list.put(Bytes.utf8("k"), "v2")).isEqualTo("v1");
    assertThat(list.get(Bytes.utf8("k"))).isEqualTo("v2");
    assertThat(list.size()).isEqualTo(1);
  }

  @Test
  void iteratesInUnsignedOrderWithRangeBounds() {
    SkipList<String> list = new SkipList<>();
    for (String k : List.of("d", "a", "c", "b", "e")) {
      list.put(Bytes.utf8(k), k);
    }
    list.put(new byte[] {(byte) 0xFF}, "high");
    list.put(new byte[] {0x01}, "low");
    List<String> all = new ArrayList<>();
    list.iterator().forEachRemaining(e -> all.add(e.getValue()));
    assertThat(all).containsExactly("low", "a", "b", "c", "d", "e", "high");
    assertThat(keys(list.iterator(Bytes.utf8("b"), Bytes.utf8("d")))).containsExactly("b", "c");
    assertThat(keys(list.iterator(Bytes.utf8("bb"), Bytes.utf8("z"))))
        .containsExactly("c", "d", "e");
  }

  @Test
  void levelsStayLogarithmic() {
    SkipList<Integer> list = new SkipList<>();
    for (int i = 0; i < 100_000; i++) {
      list.put(Bytes.utf8(String.format("%08d", i)), i);
    }
    assertThat(list.levels()).isBetween(4, SkipList.MAX_LEVEL);
    for (int i = 0; i < 1000; i++) {
      assertThat(SkipList.randomLevel()).isBetween(1, SkipList.MAX_LEVEL);
    }
  }

  @Test
  void readersSeeConsistentListWhileWriterInserts() throws Exception {
    SkipList<Integer> list = new SkipList<>();
    AtomicBoolean done = new AtomicBoolean();
    AtomicReference<String> failure = new AtomicReference<>();
    CountDownLatch started = new CountDownLatch(1);
    Thread reader =
        new Thread(
            () -> {
              started.countDown();
              while (!done.get()) {
                byte[] prev = null;
                Iterator<Map.Entry<byte[], Integer>> it = list.iterator();
                while (it.hasNext()) {
                  byte[] k = it.next().getKey();
                  if (prev != null && Bytes.compare(prev, k) >= 0) {
                    failure.set("out of order");
                  }
                  prev = k;
                }
              }
            });
    reader.start();
    started.await();
    for (int i = 0; i < 50_000; i++) {
      list.put(Bytes.utf8(Integer.toString(i * 7919 % 50_000)), i);
    }
    done.set(true);
    reader.join();
    assertThat(failure.get()).isNull();
    assertThat(list.size()).isEqualTo(50_000);
  }

  // Property: after any sequence of puts the skip list agrees with java.util.TreeMap.
  @Property(tries = 200)
  void behavesLikeTreeMap(@ForAll @Size(max = 300) List<@Size(max = 6) List<Byte>> rawKeys) {
    SkipList<Integer> list = new SkipList<>();
    TreeMap<byte[], Integer> model = new TreeMap<>(Bytes.COMPARATOR);
    int i = 0;
    for (List<Byte> raw : rawKeys) {
      byte[] key = new byte[raw.size()];
      for (int j = 0; j < key.length; j++) {
        key[j] = raw.get(j);
      }
      Integer expectedOld = model.put(key, i);
      assertThat(list.put(key, i)).isEqualTo(expectedOld);
      i++;
    }
    assertThat(list.size()).isEqualTo(model.size());
    Iterator<Map.Entry<byte[], Integer>> it = list.iterator();
    for (Map.Entry<byte[], Integer> e : model.entrySet()) {
      Map.Entry<byte[], Integer> actual = it.next();
      assertThat(actual.getKey()).isEqualTo(e.getKey());
      assertThat(actual.getValue()).isEqualTo(e.getValue());
      assertThat(list.get(e.getKey())).isEqualTo(e.getValue());
    }
    assertThat(it.hasNext()).isFalse();
  }

  // Property: unsigned comparison is a total order consistent with equals.
  @Property(tries = 300)
  void compareIsAntisymmetric(@ForAll byte[] a, @ForAll byte[] b) {
    assertThat(Integer.signum(Bytes.compare(a, b))).isEqualTo(-Integer.signum(Bytes.compare(b, a)));
    assertThat(Bytes.compare(a, b) == 0).isEqualTo(Bytes.equals(a, b));
  }
}

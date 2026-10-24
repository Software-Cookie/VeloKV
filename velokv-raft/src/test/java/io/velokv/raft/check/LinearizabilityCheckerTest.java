package io.velokv.raft.check;

import static org.assertj.core.api.Assertions.assertThat;

import io.velokv.raft.check.Operation.Kind;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class LinearizabilityCheckerTest {

  private final List<Operation> ops = new ArrayList<>();

  // Adds a completed operation on key "k".
  private void op(Kind kind, String value, String expected, String output, long start, long end) {
    ops.add(new Operation(ops.size(), "c", kind, "k", value, expected, output, start, end));
  }

  @Test
  void sequentialHistoryIsLinearizable() {
    op(Kind.WRITE, "a", null, "OK", 0, 1);
    op(Kind.READ, null, null, "a", 2, 3);
    op(Kind.CAS, "b", "a", "TRUE", 4, 5);
    op(Kind.CAS, "c", "a", "FALSE", 6, 7);
    op(Kind.READ, null, null, "b", 8, 9);
    assertThat(LinearizabilityChecker.check(ops).ok()).isTrue();
  }

  @Test
  void concurrentOperationsMayBeOrderedEitherWay() {
    op(Kind.WRITE, "a", null, "OK", 0, 10);
    op(Kind.WRITE, "b", null, "OK", 1, 9);
    op(Kind.READ, null, null, "a", 11, 12);
    assertThat(LinearizabilityChecker.check(ops).ok()).isTrue();
  }

  @Test
  void staleReadAfterACompletedWriteIsCaught() {
    op(Kind.WRITE, "a", null, "OK", 0, 1);
    op(Kind.WRITE, "b", null, "OK", 2, 3);
    op(Kind.READ, null, null, "a", 4, 5);
    LinearizabilityChecker.Result r = LinearizabilityChecker.check(ops);
    assertThat(r.ok()).isFalse();
    assertThat(r.failingKey()).isEqualTo("k");
    assertThat(r.failingHistory()).hasSize(3);
  }

  @Test
  void lostAcknowledgedWriteIsCaught() {
    op(Kind.WRITE, "a", null, "OK", 0, 1);
    op(Kind.READ, null, null, null, 2, 3);
    assertThat(LinearizabilityChecker.check(ops).ok()).isFalse();
  }

  @Test
  void unknownWriteMayOrMayNotHaveHappened() {
    op(Kind.WRITE, "a", null, "OK", 0, 1);
    op(Kind.WRITE, "x", null, null, 2, Long.MAX_VALUE);
    op(Kind.READ, null, null, "a", 3, 4);
    op(Kind.READ, null, null, "x", 5, 6);
    assertThat(LinearizabilityChecker.check(ops).ok()).isTrue();
    ops.clear();
    op(Kind.WRITE, "a", null, "OK", 0, 1);
    op(Kind.WRITE, "x", null, null, 2, Long.MAX_VALUE);
    op(Kind.READ, null, null, "a", 3, 4);
    assertThat(LinearizabilityChecker.check(ops).ok()).isTrue();
  }

  @Test
  void doubleAppliedCasIsCaught() {
    op(Kind.CAS, "a", null, "TRUE", 0, 1);
    op(Kind.CAS, "b", null, "TRUE", 2, 3);
    assertThat(LinearizabilityChecker.check(ops).ok()).isFalse();
    ops.clear();
    op(Kind.CAS, "a", null, null, 0, Long.MAX_VALUE);
    op(Kind.READ, null, null, null, 1, 2);
    op(Kind.READ, null, null, "a", 3, 4);
    assertThat(LinearizabilityChecker.check(ops).ok()).isTrue();
  }

  @Test
  void keysAreCheckedIndependentlyAndHistoryHelpersWork() {
    History h = new History();
    int w = h.invoke("c", Kind.WRITE, "x", "1", null, 0);
    h.ok(w, "OK", 1);
    int r = h.invoke("c", Kind.READ, "y", null, null, 2);
    h.ok(r, null, 3);
    int failed = h.invoke("c", Kind.READ, "y", null, null, 4);
    h.fail(failed);
    h.invoke("c", Kind.WRITE, "y", "2", null, 5);
    h.closeOpen();
    assertThat(h.operations()).hasSize(3);
    assertThat(h.operations().get(2).unknown()).isTrue();
    assertThat(LinearizabilityChecker.check(h.operations()).ok()).isTrue();
  }
}

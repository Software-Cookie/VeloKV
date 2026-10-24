package io.velokv.raft.check;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.Comparator;
import java.util.Deque;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

// Linearizability checker after Wing & Gong (1993) with Lowe's memoization (2017), the algorithm
// behind Knossos and Porcupine, written from scratch.
//
// A history is linearizable if every operation can be given one instant between its invocation
// and its completion such that, in that order, the results match the sequential model.
//
// Method (per key; keys are independent registers, so the history is split by key first):
//   1. Turn operations into a time-ordered list of call and return events.
//   2. Depth-first search: take the first call whose operation may legally come next (the model
//      accepts its observed output), "linearize" it by removing its call and return from the list,
//      and continue. Reaching a return event whose call was not linearized means some earlier
//      choice was wrong: backtrack.
//   3. Memoize (set of linearized operations, model state) pairs already explored; a repeat can
//      never succeed, which prunes most of the exponential search.
// Operations with unknown outcome may take effect or not (the model offers both next states) and
// never block the search, because their return event sits at the end of time.
//
// Complexity: exponential in the worst case (the problem is NP-complete), fast in practice for a
// few hundred operations per key.
public final class LinearizabilityChecker {

  // Outcome of a check: ok, or the first key whose history could not be linearized.
  public record Result(boolean ok, String failingKey, List<Operation> failingHistory) {}

  // One call or return in the event list (a doubly linked node).
  private static final class Event {
    final Operation op;
    final boolean isCall;
    final long time;
    Event prev;
    Event next;
    Event match;

    Event(Operation op, boolean isCall, long time) {
      this.op = op;
      this.isCall = isCall;
      this.time = time;
    }
  }

  // A DFS frame: the call that was linearized, the state before it, and which choice was taken.
  private record Frame(Event call, String stateBefore, int choice) {}

  private LinearizabilityChecker() {}

  // Splits the history by key and checks each part; returns the first failing key, if any.
  public static Result check(List<Operation> history) {
    Map<String, List<Operation>> byKey = new TreeMap<>();
    for (Operation op : history) {
      byKey.computeIfAbsent(op.key(), k -> new ArrayList<>()).add(op);
    }
    for (Map.Entry<String, List<Operation>> e : byKey.entrySet()) {
      if (!checkKey(e.getValue())) {
        return new Result(false, e.getKey(), e.getValue());
      }
    }
    return new Result(true, null, List.of());
  }

  // Checks the operations of a single key, starting from an absent value.
  static boolean checkKey(List<Operation> ops) {
    Event head = buildEvents(ops);
    int n = ops.size();
    BitSet linearized = new BitSet(n);
    Set<CacheKey> seen = new HashSet<>();
    Deque<Frame> stack = new ArrayDeque<>();
    String state = null;
    Event entry = head.next;
    int choice = 0;
    while (head.next != null) {
      if (entry != null && entry.isCall) {
        List<String> nextStates = RegisterModel.step(state, entry.op);
        boolean advanced = false;
        for (int c = choice; c < nextStates.size(); c++) {
          BitSet after = (BitSet) linearized.clone();
          after.set(index(entry.op));
          if (seen.add(new CacheKey(after, nextStates.get(c)))) {
            stack.push(new Frame(entry, state, c));
            state = nextStates.get(c);
            linearized = after;
            lift(entry);
            entry = head.next;
            choice = 0;
            advanced = true;
            break;
          }
        }
        if (!advanced) {
          entry = entry.next;
          choice = 0;
        }
      } else {
        if (stack.isEmpty()) {
          return false;
        }
        Frame f = stack.pop();
        state = f.stateBefore();
        linearized.clear(index(f.call().op));
        unlift(f.call());
        entry = f.call();
        choice = f.choice() + 1;
      }
    }
    return true;
  }

  // Memo key: which operations are linearized and the resulting state.
  private record CacheKey(BitSet linearized, String state) {}

  // Returns the dense index of an operation inside its key's history.
  private static int index(Operation op) {
    return op.id();
  }

  // Builds the time-ordered, doubly linked event list with a sentinel head.
  private static Event buildEvents(List<Operation> ops) {
    List<Event> events = new ArrayList<>();
    for (Operation op : renumber(ops)) {
      Event call = new Event(op, true, op.invoke());
      Event ret = new Event(op, false, op.complete());
      call.match = ret;
      ret.match = call;
      events.add(call);
      events.add(ret);
    }
    // Calls sort before returns at the same instant, so touching operations count as concurrent.
    events.sort(Comparator.comparingLong((Event e) -> e.time).thenComparing(e -> e.isCall ? 0 : 1));
    Event head = new Event(null, false, Long.MIN_VALUE);
    Event prev = head;
    for (Event e : events) {
      prev.next = e;
      e.prev = prev;
      prev = e;
    }
    return head;
  }

  // Gives operations ids 0..n-1 so they index the BitSet.
  private static List<Operation> renumber(List<Operation> ops) {
    List<Operation> out = new ArrayList<>(ops.size());
    for (int i = 0; i < ops.size(); i++) {
      Operation o = ops.get(i);
      out.add(
          new Operation(
              i,
              o.client(),
              o.kind(),
              o.key(),
              o.value(),
              o.expected(),
              o.output(),
              o.invoke(),
              o.complete()));
    }
    return out;
  }

  // Removes a call and its matching return from the list.
  private static void lift(Event call) {
    call.prev.next = call.next;
    if (call.next != null) {
      call.next.prev = call.prev;
    }
    Event ret = call.match;
    ret.prev.next = ret.next;
    if (ret.next != null) {
      ret.next.prev = ret.prev;
    }
  }

  // Puts a lifted call and its return back in their original positions.
  private static void unlift(Event call) {
    Event ret = call.match;
    ret.prev.next = ret;
    if (ret.next != null) {
      ret.next.prev = ret;
    }
    call.prev.next = call;
    if (call.next != null) {
      call.next.prev = call;
    }
  }
}

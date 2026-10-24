package io.velokv.raft.check;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

// Records invocations and completions of client operations during a test run.
public final class History {

  // An operation that has started but not finished.
  private record Pending(
      String client, Operation.Kind kind, String key, String value, String expected, long invoke) {}

  private final Map<Integer, Pending> pending = new HashMap<>();
  private final List<Operation> done = new ArrayList<>();
  private int nextId;

  // Records the moment a client starts an operation and returns its id.
  public synchronized int invoke(
      String client, Operation.Kind kind, String key, String value, String expected, long now) {
    int id = nextId++;
    pending.put(id, new Pending(client, kind, key, value, expected, now));
    return id;
  }

  // Records a successful completion with its observed output.
  public synchronized void ok(int id, String output, long now) {
    Pending p = pending.remove(id);
    done.add(
        new Operation(
            id, p.client(), p.kind(), p.key(), p.value(), p.expected(), output, p.invoke(), now));
  }

  // Records an operation whose outcome is unknown (it may or may not have taken effect).
  public synchronized void info(int id) {
    Pending p = pending.remove(id);
    done.add(
        new Operation(
            id,
            p.client(),
            p.kind(),
            p.key(),
            p.value(),
            p.expected(),
            null,
            p.invoke(),
            Long.MAX_VALUE));
  }

  // Drops an operation that certainly had no effect (a failed read).
  public synchronized void fail(int id) {
    pending.remove(id);
  }

  // Marks every operation still in flight as unknown.
  public synchronized void closeOpen() {
    for (Integer id : List.copyOf(pending.keySet())) {
      info(id);
    }
  }

  // Returns all finished operations.
  public synchronized List<Operation> operations() {
    return List.copyOf(done);
  }
}

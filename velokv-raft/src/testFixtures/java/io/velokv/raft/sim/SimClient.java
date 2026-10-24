package io.velokv.raft.sim;

import io.velokv.raft.NotLeaderException;
import io.velokv.raft.RaftNode;
import io.velokv.raft.check.History;
import io.velokv.raft.check.Operation;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeoutException;

// A client running inside the simulation. It issues random reads, writes and compare-and-sets on
// a few keys, one operation at a time, and records each in a History for the linearizability
// checker.
//
// Writes retry with the same (client, sequence), so the state machine applies them at most once.
// A write that still has no answer when the run ends is recorded as "unknown" (it may or may not
// have happened). A read that fails had no effect and is dropped.
public final class SimClient {

  // Retries are safe (the state machine de-duplicates by client and sequence), so clients keep
  // trying for about 20 seconds (40 attempts of up to 500 ms); "unknown outcome" operations stay
  // rare, which keeps the
  // linearizability search small.
  private static final int MAX_ATTEMPTS = 40;
  private static final long ATTEMPT_TIMEOUT_MILLIS = 500;

  private final String name;
  private final SimCluster cluster;
  private final History history;
  private final List<String> keys;
  private final Random random;
  private long sequence;
  private String leaderHint;
  private boolean stopped;
  private int completed;

  // Creates a client; call start() to begin issuing operations.
  public SimClient(String name, SimCluster cluster, History history, List<String> keys, long seed) {
    this.name = name;
    this.cluster = cluster;
    this.history = history;
    this.keys = keys;
    this.random = new Random(seed);
  }

  // Starts the operation loop.
  public void start() {
    scheduleNext();
  }

  // Stops issuing new operations (operations in flight still finish or time out).
  public void stop() {
    stopped = true;
  }

  // Returns how many operations completed successfully.
  public int completed() {
    return completed;
  }

  // Waits a short random time, then issues the next operation.
  private void scheduleNext() {
    cluster.clock().schedule(this::issue, 20 + random.nextInt(80));
  }

  // Chooses and starts one random operation.
  private void issue() {
    if (stopped) {
      return;
    }
    String key = keys.get(random.nextInt(keys.size()));
    int dice = random.nextInt(10);
    long now = cluster.clock().now();
    if (dice < 4) {
      int id = history.invoke(name, Operation.Kind.READ, key, null, null, now);
      attempt(id, Operation.Kind.READ, key, null, null, 0, 0);
      return;
    }
    long seq = ++sequence;
    String value = name + "-" + seq;
    if (dice < 7) {
      int id = history.invoke(name, Operation.Kind.WRITE, key, value, null, now);
      attempt(id, Operation.Kind.WRITE, key, value, null, seq, 0);
    } else {
      String expected =
          random.nextInt(4) == 0 ? null : name + "-" + Math.max(1, seq - 1 - random.nextInt(3));
      int id = history.invoke(name, Operation.Kind.CAS, key, value, expected, now);
      attempt(id, Operation.Kind.CAS, key, value, expected, seq, 0);
    }
  }

  // Sends the operation to the believed leader and handles the outcome.
  private void attempt(
      int id, Operation.Kind kind, String key, String value, String expected, long seq, int n) {
    RaftNode target = pickTarget();
    if (target == null) {
      retryOrGiveUp(id, kind, key, value, expected, seq, n, null);
      return;
    }
    String targetId = target.config().nodeId();
    CompletableFuture<String> f;
    if (kind == Operation.Kind.READ) {
      f = target.readIndex().thenApply(i -> cluster.member(targetId).stateMachine().get(key));
    } else {
      byte[] cmd =
          kind == Operation.Kind.WRITE
              ? KvTestStateMachine.put(name, seq, key, value)
              : KvTestStateMachine.cas(name, seq, key, expected, value);
      f = target.propose(cmd).thenApply(b -> new String(b, StandardCharsets.UTF_8));
    }
    withTimeout(f, ATTEMPT_TIMEOUT_MILLIS)
        .whenComplete(
            (out, err) -> {
              if (err == null) {
                leaderHint = targetId;
                completed++;
                history.ok(id, out, cluster.clock().now());
                scheduleNext();
              } else {
                retryOrGiveUp(id, kind, key, value, expected, seq, n, err);
              }
            });
  }

  // Fails the attempt if it takes longer than the timeout in virtual time, like a gRPC deadline:
  // a proposal sent to a deposed leader that cannot commit would otherwise hang forever.
  private <T> CompletableFuture<T> withTimeout(CompletableFuture<T> f, long millis) {
    CompletableFuture<T> out = new CompletableFuture<>();
    cluster
        .clock()
        .schedule(
            () -> out.completeExceptionally(new TimeoutException("attempt timed out")), millis);
    f.whenComplete(
        (v, e) -> {
          if (e != null) {
            out.completeExceptionally(e);
          } else {
            out.complete(v);
          }
        });
    return out;
  }

  // Retries after a short pause, or records the final outcome once attempts are exhausted.
  private void retryOrGiveUp(
      int id,
      Operation.Kind kind,
      String key,
      String value,
      String expected,
      long seq,
      int n,
      Throwable err) {
    Throwable cause =
        err instanceof CompletionException && err.getCause() != null ? err.getCause() : err;
    leaderHint = cause instanceof NotLeaderException nl ? nl.leaderId() : null;
    if (n + 1 < MAX_ATTEMPTS) {
      cluster
          .clock()
          .schedule(
              () -> attempt(id, kind, key, value, expected, seq, n + 1), 20 + random.nextInt(30));
      return;
    }
    if (kind == Operation.Kind.READ) {
      history.fail(id);
    } else {
      history.info(id);
    }
    scheduleNext();
  }

  // Returns the hinted leader if it runs, otherwise a random running node.
  private RaftNode pickTarget() {
    if (leaderHint != null) {
      RaftNode hinted = cluster.node(leaderHint).orElse(null);
      if (hinted != null) {
        return hinted;
      }
    }
    List<RaftNode> running = cluster.runningNodes();
    return running.isEmpty() ? null : running.get(random.nextInt(running.size()));
  }
}

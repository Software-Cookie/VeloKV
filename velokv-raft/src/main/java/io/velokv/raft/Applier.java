package io.velokv.raft;

import io.velokv.raft.log.LogEntry;
import java.util.List;
import java.util.NavigableMap;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

// Moves committed entries into the state machine and completes the clients waiting for them.
//
// Batches of committed entries are copied on the event thread and applied on a separate apply
// executor, so a slow state machine never delays heartbeats. Results come back to the event
// thread, which advances lastApplied and completes futures in log order.
//
// A client future completes successfully only if the entry applied at its index carries the term
// it was proposed in. If a different leader's entry ended up at that index, the original command
// was lost and the client gets NotLeaderException (and retries with the same id, so dedup keeps
// the retry exactly-once).
final class Applier {

  private static final Logger LOG = LoggerFactory.getLogger(Applier.class);
  private static final int MAX_BATCH = 1024;

  // A client waiting for its entry to be applied.
  private record Pending(long term, CompletableFuture<byte[]> future) {}

  private final RaftNode node;
  private final StateMachine stateMachine;
  private final Executor executor;
  private final NavigableMap<Long, Pending> pending = new TreeMap<>();
  private long queuedIndex;
  // Index and term of the last entry the state machine holds; touched only on the apply thread.
  private long smIndex;
  private long smTerm;

  // Creates the applier for a node.
  Applier(RaftNode node, StateMachine stateMachine, Executor executor) {
    this.node = node;
    this.stateMachine = stateMachine;
    this.executor = executor;
  }

  // Sets the index already handed to (or reflected in) the state machine.
  void resetTo(long appliedIndex) {
    queuedIndex = Math.max(queuedIndex, appliedIndex);
  }

  // Apply thread: records that a snapshot restore made the state machine reflect index/term.
  void markRestored(long index, long term) {
    smIndex = index;
    smTerm = term;
  }

  // Apply thread: returns the index of the last entry in the state machine.
  long stateMachineIndex() {
    return smIndex;
  }

  // Apply thread: returns the term of the last entry in the state machine.
  long stateMachineTerm() {
    return smTerm;
  }

  // Registers a future for the entry proposed at this index and term.
  void register(long index, long term, CompletableFuture<byte[]> future) {
    pending.put(index, new Pending(term, future));
  }

  // Hands every committed but not yet queued entry to the apply executor, in batches.
  void scheduleApply() {
    if (node.commitIndex <= queuedIndex) {
      return;
    }
    long from = queuedIndex + 1;
    int count = (int) Math.min(MAX_BATCH, node.commitIndex - queuedIndex);
    List<LogEntry> batch = node.log.entriesFrom(from, count, Long.MAX_VALUE);
    queuedIndex = from + batch.size() - 1;
    executor.execute(() -> applyBatch(batch));
  }

  // Apply thread: runs each command through the state machine and reports back to the loop.
  private void applyBatch(List<LogEntry> batch) {
    byte[][] results = new byte[batch.size()][];
    try {
      for (int i = 0; i < batch.size(); i++) {
        LogEntry e = batch.get(i);
        results[i] =
            e.type() == LogEntry.Type.COMMAND ? stateMachine.apply(e.index(), e.data()) : null;
        smIndex = e.index();
        smTerm = e.term();
      }
    } catch (RuntimeException e) {
      LOG.error("state machine failed; stopping raft node {}", node.config.nodeId(), e);
      node.stop();
      return;
    }
    node.run(() -> onApplied(batch, results));
  }

  // Event thread: advances lastApplied, completes waiting clients, and queues more work.
  private void onApplied(List<LogEntry> batch, byte[][] results) {
    for (int i = 0; i < batch.size(); i++) {
      LogEntry e = batch.get(i);
      Pending p = pending.remove(e.index());
      if (p == null) {
        continue;
      }
      if (p.term() == e.term()) {
        p.future().complete(results[i]);
      } else {
        p.future().completeExceptionally(new NotLeaderException(node.leaderId));
      }
    }
    node.lastApplied = Math.max(node.lastApplied, batch.get(batch.size() - 1).index());
    node.onApplied();
    scheduleApply();
  }

  // Fails every waiting client, for example when this node stops being leader.
  void failAll(RuntimeException reason) {
    for (Pending p : pending.values()) {
      p.future().completeExceptionally(reason);
    }
    pending.clear();
  }
}

package io.velokv.raft;

import io.velokv.raft.log.LogEntry;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicBoolean;

// Group commit for client proposals. Callers on any thread add to a lock-free queue; one drain
// task on the event thread turns everything queued so far into consecutive log entries, appends
// them with a single fsync, and starts replication. Under load, one disk flush and one round of
// AppendEntries carry many client writes.
final class ProposalBatcher {

  // One client command and the future that receives its result.
  private record Proposal(byte[] command, CompletableFuture<byte[]> future) {}

  private final RaftNode node;
  private final ConcurrentLinkedQueue<Proposal> queue = new ConcurrentLinkedQueue<>();
  private final AtomicBoolean drainScheduled = new AtomicBoolean();

  // Creates the batcher for a node.
  ProposalBatcher(RaftNode node) {
    this.node = node;
  }

  // Queues a command; the future completes with the state machine's result once it is applied.
  CompletableFuture<byte[]> propose(byte[] command) {
    CompletableFuture<byte[]> f = new CompletableFuture<>();
    queue.add(new Proposal(command, f));
    if (drainScheduled.compareAndSet(false, true)) {
      node.loop.execute(this::drain);
    }
    return f;
  }

  // Event thread: appends all queued commands as one batch, or rejects them if not leader.
  private void drain() {
    drainScheduled.set(false);
    List<Proposal> batch = new ArrayList<>();
    for (Proposal p; (p = queue.poll()) != null; ) {
      batch.add(p);
    }
    if (batch.isEmpty()) {
      return;
    }
    if (node.stopped || node.role != Role.LEADER) {
      RuntimeException reason =
          node.stopped
              ? new IllegalStateException("raft node stopped")
              : new NotLeaderException(node.leaderId);
      batch.forEach(p -> p.future().completeExceptionally(reason));
      return;
    }
    List<LogEntry> entries = new ArrayList<>(batch.size());
    long index = node.log.lastIndex();
    for (Proposal p : batch) {
      index++;
      entries.add(new LogEntry(index, node.currentTerm, LogEntry.Type.COMMAND, p.command()));
      node.applier.register(index, node.currentTerm, p.future());
    }
    node.log.append(entries);
    node.replication.broadcastAppendEntries();
    node.replication.advanceCommitIndex();
  }
}

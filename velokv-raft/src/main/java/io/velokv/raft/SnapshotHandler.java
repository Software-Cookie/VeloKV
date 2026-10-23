package io.velokv.raft;

import io.velokv.raft.message.RaftMessages.InstallSnapshotRequest;
import io.velokv.raft.message.RaftMessages.InstallSnapshotResponse;
import io.velokv.raft.snapshot.SnapshotStore;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

// Snapshots and log compaction (Raft paper section 7).
//
// Taking: once snapshotThreshold entries were applied since the last snapshot, the apply thread
// writes the state machine to the store (it sees exactly the entries applied so far), then the
// event thread discards the log up to that index.
// Sending: a follower whose nextIndex falls inside the discarded prefix gets the snapshot in
// chunks with InstallSnapshot, then normal replication resumes after it.
// Receiving: chunks are written in order to a new snapshot; on the last chunk the state machine is
// restored on the apply thread and the log is reset (or trimmed, if it already holds the tail).
final class SnapshotHandler {

  private static final Logger LOG = LoggerFactory.getLogger(SnapshotHandler.class);

  // Size of one InstallSnapshot chunk.
  static final int CHUNK_BYTES = 512 * 1024;

  // Progress of sending the snapshot to one follower.
  private record Transfer(SnapshotStore.Meta meta, long offset) {}

  private final RaftNode node;
  private final SnapshotStore store;
  private final StateMachine stateMachine;
  private final Executor applyExecutor;
  private final Map<String, Transfer> transfers = new HashMap<>();
  private SnapshotStore.Writer receiving;
  private boolean taking;
  boolean installing;

  // Creates the snapshot logic for a node.
  SnapshotHandler(RaftNode node, SnapshotStore store, StateMachine sm, Executor applyExecutor) {
    this.node = node;
    this.store = store;
    this.stateMachine = sm;
    this.applyExecutor = applyExecutor;
  }

  // On startup: queues a restore of the newest snapshot on the apply thread and returns the index
  // it covers (0 if there is none). lastApplied moves forward once the restore has run.
  long restoreOnStart() {
    Optional<SnapshotStore.Meta> latest = store.latest();
    if (latest.isEmpty()) {
      return node.log.snapshotIndex();
    }
    SnapshotStore.Meta m = latest.get();
    applyExecutor.execute(
        () -> {
          restore(m);
          node.run(() -> markApplied(m.index()));
        });
    return m.index();
  }

  // Apply thread: replaces the state machine with the newest snapshot.
  private void restore(SnapshotStore.Meta m) {
    try (InputStream in = store.openLatest()) {
      stateMachine.restoreSnapshot(in);
      node.applier.markRestored(m.index(), m.term());
    } catch (IOException e) {
      throw new UncheckedIOException("cannot restore snapshot " + m, e);
    }
  }

  // Event thread: records that the state machine now reflects the log up to index.
  private void markApplied(long index) {
    node.lastApplied = Math.max(node.lastApplied, index);
    node.onApplied();
  }

  // Takes a snapshot when enough entries were applied since the last one.
  void maybeTakeSnapshot() {
    long threshold = node.config.snapshotThreshold();
    if (taking || threshold <= 0 || node.lastApplied - node.log.snapshotIndex() < threshold) {
      return;
    }
    taking = true;
    applyExecutor.execute(this::takeSnapshot);
  }

  // Apply thread: writes the state machine as of the last applied entry, then compacts the log.
  private void takeSnapshot() {
    long index = node.applier.stateMachineIndex();
    long term = node.applier.stateMachineTerm();
    SnapshotStore.Writer w = store.begin(index, term);
    try {
      stateMachine.writeSnapshot(w.stream());
      SnapshotStore.Meta m = w.commit();
      node.run(
          () -> {
            taking = false;
            node.log.compactUpTo(m.index(), m.term());
            LOG.info(
                "raft {}/{} snapshot at {} ({} bytes)",
                node.config.groupId(),
                node.config.nodeId(),
                m.index(),
                m.sizeBytes());
          });
    } catch (IOException | RuntimeException e) {
      w.abort();
      LOG.error("snapshot at {} failed", index, e);
      node.run(() -> taking = false);
    }
  }

  // Leader: sends the next chunk of the newest snapshot to a follower whose nextIndex lies
  // before the start of the log.
  void sendSnapshot(String peer, FollowerProgress p) {
    Optional<SnapshotStore.Meta> latest = store.latest();
    if (latest.isEmpty()) {
      return;
    }
    Transfer t = transfers.get(peer);
    if (t == null || !t.meta().equals(latest.get())) {
      t = new Transfer(latest.get(), 0);
    }
    byte[] chunk;
    try {
      chunk = store.readChunk(t.meta(), t.offset(), CHUNK_BYTES);
    } catch (RuntimeException e) {
      transfers.remove(peer);
      return;
    }
    boolean done = t.offset() + chunk.length >= t.meta().sizeBytes();
    InstallSnapshotRequest req =
        new InstallSnapshotRequest(
            node.currentTerm,
            node.config.nodeId(),
            t.meta().index(),
            t.meta().term(),
            t.offset(),
            chunk,
            done);
    p.inFlight = true;
    long term = node.currentTerm;
    Transfer sent = t;
    node.transport
        .installSnapshot(peer, req)
        .whenComplete(
            (resp, err) ->
                node.run(() -> onChunkResponse(peer, term, sent, chunk.length, done, resp, err)));
  }

  // Leader: continues, finishes or restarts a transfer based on the follower's answer.
  private void onChunkResponse(
      String peer,
      long termAtSend,
      Transfer sent,
      int length,
      boolean done,
      InstallSnapshotResponse resp,
      Throwable err) {
    FollowerProgress p = node.progress.get(peer);
    if (p != null && node.currentTerm == termAtSend) {
      p.inFlight = false;
    }
    if (err != null || node.stepDownIfHigherTerm(resp.term())) {
      return;
    }
    if (node.role != Role.LEADER || node.currentTerm != termAtSend || p == null) {
      return;
    }
    p.lastContactMillis = node.loop.nowMillis();
    if (!resp.success()) {
      transfers.remove(peer);
    } else if (done) {
      transfers.remove(peer);
      p.onSuccess(sent.meta().index());
      node.replication.replicateTo(peer);
    } else {
      transfers.put(peer, new Transfer(sent.meta(), sent.offset() + length));
      sendSnapshot(peer, p);
    }
  }

  // Follower: accepts one chunk; the last chunk triggers a restore whose completion answers.
  CompletableFuture<InstallSnapshotResponse> handleInstallSnapshot(InstallSnapshotRequest req) {
    if (req.term() < node.currentTerm) {
      return reply(false);
    }
    if (req.term() > node.currentTerm || node.role != Role.FOLLOWER) {
      node.becomeFollower(req.term(), req.leaderId());
    } else {
      node.leaderId = req.leaderId();
      node.resetElectionTimer();
    }
    node.lastLeaderContactMillis = node.loop.nowMillis();
    if (installing) {
      return reply(false);
    }
    if (req.lastIncludedIndex() <= node.commitIndex) {
      abortReceiving();
      return reply(true);
    }
    if (req.offset() == 0) {
      abortReceiving();
      receiving = store.begin(req.lastIncludedIndex(), req.lastIncludedTerm());
    } else if (receiving == null
        || receiving.index() != req.lastIncludedIndex()
        || receiving.bytesWritten() != req.offset()) {
      return reply(false);
    }
    try {
      receiving.stream().write(req.data());
    } catch (IOException e) {
      abortReceiving();
      return reply(false);
    }
    return req.done() ? install() : reply(true);
  }

  // Follower: commits the received snapshot and restores it on the apply thread.
  private CompletableFuture<InstallSnapshotResponse> install() {
    SnapshotStore.Meta m = receiving.commit();
    receiving = null;
    installing = true;
    CompletableFuture<InstallSnapshotResponse> f = new CompletableFuture<>();
    applyExecutor.execute(
        () -> {
          try {
            restore(m);
            node.run(() -> finishInstall(m, f));
          } catch (RuntimeException e) {
            LOG.error("installing snapshot {} failed", m, e);
            node.run(
                () -> {
                  installing = false;
                  f.complete(new InstallSnapshotResponse(node.currentTerm, false));
                });
          }
        });
    return f;
  }

  // Follower: aligns the log with the installed snapshot and answers the leader.
  private void finishInstall(SnapshotStore.Meta m, CompletableFuture<InstallSnapshotResponse> f) {
    if (node.log.hasTermAt(m.index()) && node.log.termAt(m.index()) == m.term()) {
      node.log.compactUpTo(m.index(), m.term());
    } else {
      node.log.resetTo(m.index(), m.term());
    }
    node.commitIndex = Math.max(node.commitIndex, m.index());
    node.applier.resetTo(Math.max(node.lastApplied, m.index()));
    installing = false;
    markApplied(m.index());
    node.onCommitAdvanced();
    f.complete(new InstallSnapshotResponse(node.currentTerm, true));
  }

  // Discards a partially received snapshot.
  private void abortReceiving() {
    if (receiving != null) {
      receiving.abort();
      receiving = null;
    }
  }

  // Returns an already completed response.
  private CompletableFuture<InstallSnapshotResponse> reply(boolean success) {
    return CompletableFuture.completedFuture(
        new InstallSnapshotResponse(node.currentTerm, success));
  }
}

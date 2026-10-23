package io.velokv.raft;

import io.velokv.raft.log.HardStateStore;
import io.velokv.raft.log.HardStateStore.HardState;
import io.velokv.raft.log.LogEntry;
import io.velokv.raft.log.RaftLog;
import io.velokv.raft.message.RaftMessages.AppendEntriesRequest;
import io.velokv.raft.message.RaftMessages.AppendEntriesResponse;
import io.velokv.raft.message.RaftMessages.InstallSnapshotRequest;
import io.velokv.raft.message.RaftMessages.InstallSnapshotResponse;
import io.velokv.raft.message.RaftMessages.RequestVoteRequest;
import io.velokv.raft.message.RaftMessages.RequestVoteResponse;
import io.velokv.raft.snapshot.SnapshotStore;
import io.velokv.raft.time.RaftScheduler;
import io.velokv.raft.time.RaftScheduler.Cancellable;
import io.velokv.raft.transport.RaftTransport;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

// One member of one Raft group, written from scratch after the Raft paper (Ongaro & Ousterhout).
//
// Threading (ADR-003): every state change runs on the node's single event thread (RaftScheduler).
// RPC handlers, timers and transport callbacks only enqueue tasks, so the algorithm needs no
// locks and the simulator can replay a whole cluster deterministically. Fields read by other
// threads for status are volatile; they are written only on the event thread.
//
// Responsibilities are split: ElectionHandler (timeouts, pre-vote, votes), ReplicationHandler
// (AppendEntries, commit rule). This class owns the state and the role transitions.
public final class RaftNode implements AutoCloseable {

  private static final Logger LOG = LoggerFactory.getLogger(RaftNode.class);

  // Everything a node needs from its environment. applyExecutor runs state-machine work off the
  // event thread (a single-threaded executor in production, the simulator's clock in tests).
  public record Dependencies(
      RaftLog log,
      HardStateStore hardState,
      RaftTransport transport,
      RaftScheduler scheduler,
      StateMachine stateMachine,
      Executor applyExecutor,
      SnapshotStore snapshotStore) {}

  final RaftConfig config;
  final RaftLog log;
  final HardStateStore hardState;
  final RaftTransport transport;
  final RaftScheduler loop;
  final ElectionHandler election;
  final ReplicationHandler replication;
  final Applier applier;
  final ProposalBatcher proposals;
  final ReadIndexHandler reads;
  final SnapshotHandler snapshots;
  final Map<String, FollowerProgress> progress = new ConcurrentHashMap<>();

  volatile Role role = Role.FOLLOWER;
  volatile long currentTerm;
  volatile String leaderId;
  volatile long commitIndex;
  volatile long lastApplied;
  volatile boolean stopped;
  String votedFor;
  long lastLeaderContactMillis = Long.MIN_VALUE / 2;
  private Cancellable electionTimer;
  private Cancellable heartbeatTimer;

  // Creates a node; call start() to begin participating.
  public RaftNode(RaftConfig config, Dependencies deps) {
    this.config = config;
    this.log = deps.log();
    this.hardState = deps.hardState();
    this.transport = deps.transport();
    this.loop = deps.scheduler();
    this.election = new ElectionHandler(this);
    this.replication = new ReplicationHandler(this);
    this.applier = new Applier(this, deps.stateMachine(), deps.applyExecutor());
    this.proposals = new ProposalBatcher(this);
    this.reads = new ReadIndexHandler(this);
    this.snapshots =
        new SnapshotHandler(this, deps.snapshotStore(), deps.stateMachine(), deps.applyExecutor());
  }

  // Loads persistent state and starts as a follower with a fresh election timer.
  public void start() {
    run(
        () -> {
          HardState hs = hardState.load();
          currentTerm = hs.term();
          votedFor = hs.votedFor();
          long base = snapshots.restoreOnStart();
          commitIndex = base;
          applier.resetTo(base);
          becomeFollower(currentTerm, null);
          LOG.info("raft {}/{} started at term {}", config.groupId(), config.nodeId(), currentTerm);
        });
  }

  // Leader only: appends the command to the log, replicates it, and returns a future that
  // completes with the state machine's result once the entry is committed and applied. Fails with
  // NotLeaderException on a follower or if leadership is lost before the entry commits.
  public CompletableFuture<byte[]> propose(byte[] command) {
    return proposals.propose(command);
  }

  // Leader only: returns a future that completes once local state may be read linearizably
  // (ReadIndex or lease). Fails with NotLeaderException if this node is not or stops being leader.
  public CompletableFuture<Long> readIndex() {
    CompletableFuture<Long> f = new CompletableFuture<>();
    loop.execute(
        () -> {
          if (stopped) {
            f.completeExceptionally(new IllegalStateException("raft node stopped"));
          } else {
            reads.readIndex(f);
          }
        });
    return f;
  }

  // Handles a RequestVote RPC from a peer; the answer is produced on the event thread.
  public CompletableFuture<RequestVoteResponse> handleRequestVote(RequestVoteRequest request) {
    return onLoop(() -> election.handleRequestVote(request));
  }

  // Handles one InstallSnapshot chunk from a leader; the answer is produced on the event thread
  // (after the state machine is restored, for the last chunk).
  public CompletableFuture<InstallSnapshotResponse> handleInstallSnapshot(
      InstallSnapshotRequest request) {
    CompletableFuture<InstallSnapshotResponse> f = new CompletableFuture<>();
    loop.execute(
        () -> {
          if (stopped) {
            f.completeExceptionally(new IllegalStateException("raft node stopped"));
            return;
          }
          snapshots
              .handleInstallSnapshot(request)
              .whenComplete(
                  (r, e) -> {
                    if (e != null) {
                      f.completeExceptionally(e);
                    } else {
                      f.complete(r);
                    }
                  });
        });
    return f;
  }

  // Handles an AppendEntries RPC from a leader; the answer is produced on the event thread.
  public CompletableFuture<AppendEntriesResponse> handleAppendEntries(
      AppendEntriesRequest request) {
    return onLoop(() -> replication.handleAppendEntries(request));
  }

  // Runs a supplier on the event thread and returns its result as a future.
  <T> CompletableFuture<T> onLoop(Supplier<T> work) {
    CompletableFuture<T> f = new CompletableFuture<>();
    loop.execute(
        () -> {
          if (stopped) {
            f.completeExceptionally(new IllegalStateException("raft node stopped"));
            return;
          }
          try {
            f.complete(work.get());
          } catch (RuntimeException e) {
            f.completeExceptionally(e);
          }
        });
    return f;
  }

  // Runs a task on the event thread unless the node has stopped.
  void run(Runnable task) {
    loop.execute(
        () -> {
          if (!stopped) {
            task.run();
          }
        });
  }

  // Saves currentTerm and votedFor durably; must happen before replying to any RPC.
  void persistHardState() {
    hardState.save(new HardState(currentTerm, votedFor));
  }

  // Moves to follower with the given term, clears the vote if the term increased, stops leader
  // duties, and resets the election timer.
  void becomeFollower(long term, String leader) {
    boolean wasLeader = role == Role.LEADER;
    if (term > currentTerm) {
      currentTerm = term;
      votedFor = null;
      persistHardState();
    }
    role = Role.FOLLOWER;
    leaderId = leader;
    election.cancelPreVote();
    if (heartbeatTimer != null) {
      heartbeatTimer.cancel();
      heartbeatTimer = null;
    }
    progress.clear();
    resetElectionTimer();
    if (wasLeader) {
      LOG.info("raft {}/{} stepped down at term {}", config.groupId(), config.nodeId(), term);
      onSteppedDown();
    }
  }

  // Increments the term, votes for itself, saves state, and asks every peer for a vote.
  void becomeCandidate() {
    currentTerm++;
    votedFor = config.nodeId();
    persistHardState();
    role = Role.CANDIDATE;
    leaderId = null;
    resetElectionTimer();
    LOG.debug("raft {}/{} candidate for term {}", config.groupId(), config.nodeId(), currentTerm);
    election.requestVotes();
  }

  // Becomes leader: initializes follower progress, appends a no-op of the new term (so earlier
  // entries can be committed, see Figure 8), and starts heartbeats.
  void becomeLeader() {
    role = Role.LEADER;
    leaderId = config.nodeId();
    if (electionTimer != null) {
      electionTimer.cancel();
      electionTimer = null;
    }
    long now = loop.nowMillis();
    log.append(List.of(LogEntry.noop(log.lastIndex() + 1, currentTerm)));
    progress.clear();
    for (String peer : config.peers()) {
      progress.put(peer, new FollowerProgress(log.lastIndex(), now));
    }
    LOG.info("raft {}/{} is leader for term {}", config.groupId(), config.nodeId(), currentTerm);
    replication.broadcastAppendEntries();
    replication.advanceCommitIndex();
    scheduleHeartbeat();
  }

  // Steps down to follower whenever a message carries a higher term; returns true if it did.
  boolean stepDownIfHigherTerm(long term) {
    if (term > currentTerm) {
      becomeFollower(term, null);
      return true;
    }
    return false;
  }

  // Cancels any pending election timeout and schedules a new random one.
  void resetElectionTimer() {
    if (electionTimer != null) {
      electionTimer.cancel();
    }
    int min = config.electionTimeoutMinMillis();
    int spread = config.electionTimeoutMaxMillis() - min;
    long timeout = min + loop.random().nextInt(spread + 1);
    electionTimer = loop.schedule(() -> run(election::onElectionTimeout), timeout);
  }

  // Schedules the next leader heartbeat tick.
  private void scheduleHeartbeat() {
    heartbeatTimer =
        loop.schedule(
            () ->
                run(
                    () -> {
                      if (role == Role.LEADER) {
                        replication.onHeartbeatTick();
                        if (role == Role.LEADER) {
                          scheduleHeartbeat();
                        }
                      }
                    }),
            config.heartbeatMillis());
  }

  // Fails client proposals and reads that this node can no longer complete as leader.
  void onSteppedDown() {
    NotLeaderException reason = new NotLeaderException(leaderId);
    applier.failAll(reason);
    reads.failAll(reason);
  }

  // Called whenever commitIndex grows: queues entries for applying and releases waiting reads.
  void onCommitAdvanced() {
    applier.scheduleApply();
    reads.onCommitAdvanced();
  }

  // Called on the event thread after a batch was applied (or a snapshot restored).
  void onApplied() {
    reads.onApplied(lastApplied);
    snapshots.maybeTakeSnapshot();
  }

  // Returns a point-in-time view of this member.
  public RaftStatus status() {
    Map<String, RaftStatus.Peer> peers = new LinkedHashMap<>();
    if (role == Role.LEADER) {
      long now = loop.nowMillis();
      for (Map.Entry<String, FollowerProgress> e : progress.entrySet()) {
        FollowerProgress p = e.getValue();
        peers.put(
            e.getKey(), new RaftStatus.Peer(p.matchIndex, p.nextIndex, now - p.lastContactMillis));
      }
    }
    return new RaftStatus(
        config.nodeId(),
        config.groupId(),
        role,
        currentTerm,
        leaderId,
        commitIndex,
        lastApplied,
        log.lastIndex(),
        log.snapshotIndex(),
        peers);
  }

  // Returns true if this node currently believes it is the leader.
  public boolean isLeader() {
    return role == Role.LEADER;
  }

  // Returns the current term.
  public long term() {
    return currentTerm;
  }

  // Returns the leader this node knows about, or null.
  public String leaderId() {
    return leaderId;
  }

  // Returns this node's configuration.
  public RaftConfig config() {
    return config;
  }

  // Stops all timers; later tasks are ignored. Storage stays open for the owner to close.
  public void stop() {
    stopped = true;
    loop.execute(
        () -> {
          if (electionTimer != null) {
            electionTimer.cancel();
          }
          if (heartbeatTimer != null) {
            heartbeatTimer.cancel();
          }
          IllegalStateException reason = new IllegalStateException("raft node stopped");
          applier.failAll(reason);
          reads.failAll(reason);
        });
  }

  // Stops the node.
  @Override
  public void close() {
    stop();
  }
}

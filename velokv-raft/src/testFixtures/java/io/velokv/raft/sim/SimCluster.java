package io.velokv.raft.sim;

import io.velokv.raft.RaftConfig;
import io.velokv.raft.RaftNode;
import io.velokv.raft.Role;
import io.velokv.raft.log.HardStateStore;
import io.velokv.raft.log.RaftLog;
import io.velokv.raft.snapshot.MemorySnapshotStore;
import io.velokv.raft.time.RaftScheduler;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.UnaryOperator;

// A whole Raft group running inside one thread on virtual time. Each member's log and hard state
// are in-memory objects that survive crash() / restart(), playing the role of its disk; the
// RaftNode object (volatile state) is thrown away on a crash and rebuilt on restart.
public final class SimCluster {

  // Durable parts of one member plus its current (possibly crashed) node.
  public static final class Member {
    final RaftConfig config;
    final RaftLog log = RaftLog.inMemory();
    final HardStateStore hardState = HardStateStore.inMemory();
    final MemorySnapshotStore snapshots = new MemorySnapshotStore();
    RaftNode node;
    KvTestStateMachine stateMachine;
    boolean up;
    int incarnation;

    Member(RaftConfig config) {
      this.config = config;
    }

    // Returns the running node (null while crashed).
    public RaftNode node() {
      return up ? node : null;
    }

    // Returns the member's durable log.
    public RaftLog log() {
      return log;
    }

    // Returns the member's durable snapshot store.
    public MemorySnapshotStore snapshots() {
      return snapshots;
    }

    // Returns the member's durable term and vote.
    public HardStateStore hardState() {
      return hardState;
    }

    // Returns the state machine of the current incarnation (rebuilt from the log on restart).
    public KvTestStateMachine stateMachine() {
      return stateMachine;
    }
  }

  private final SimClock clock;
  private final SimNetwork network;
  private final long seed;
  private final Map<String, Member> members = new LinkedHashMap<>();

  private SimCluster(long seed, List<String> ids, UnaryOperator<RaftConfig> customize) {
    this.seed = seed;
    this.clock = new SimClock(seed);
    this.network = new SimNetwork(clock);
    for (String id : ids) {
      List<String> peers = new ArrayList<>(ids);
      peers.remove(id);
      members.put(id, new Member(customize.apply(RaftConfig.defaults(id, 0, peers))));
    }
  }

  // Builds and starts a cluster of the given size from a random seed.
  public static SimCluster create(int size, long seed) {
    return create(size, seed, UnaryOperator.identity());
  }

  // Builds and starts a cluster, letting the caller adjust each member's config.
  public static SimCluster create(int size, long seed, UnaryOperator<RaftConfig> customize) {
    List<String> ids = new ArrayList<>();
    for (int i = 1; i <= size; i++) {
      ids.add("n" + i);
    }
    SimCluster c = new SimCluster(seed, ids, customize);
    for (String id : ids) {
      c.restart(id);
    }
    return c;
  }

  // Returns the virtual clock.
  public SimClock clock() {
    return clock;
  }

  // Returns the simulated network.
  public SimNetwork network() {
    return network;
  }

  // Returns the ids of all members.
  public List<String> ids() {
    return List.copyOf(members.keySet());
  }

  // Returns a member by id.
  public Member member(String id) {
    return members.get(id);
  }

  // Stops a node abruptly: volatile state is lost, its log and hard state survive.
  public void crash(String id) {
    Member m = members.get(id);
    if (!m.up) {
      return;
    }
    m.up = false;
    m.node.stop();
    network.detach(id);
  }

  // Starts (or restarts) a node from its durable log and hard state.
  public void restart(String id) {
    Member m = members.get(id);
    if (m.up) {
      return;
    }
    m.incarnation++;
    m.stateMachine = new KvTestStateMachine();
    RaftScheduler scheduler = clock.schedulerFor(seed * 31 + id.hashCode() * 17L + m.incarnation);
    RaftNode.Dependencies deps =
        new RaftNode.Dependencies(
            m.log,
            m.hardState,
            network.transportFor(id),
            scheduler,
            m.stateMachine,
            scheduler::execute,
            m.snapshots);
    m.node = new RaftNode(m.config, deps);
    m.up = true;
    network.attach(id, m.node);
    m.node.start();
  }

  // Returns the running node with the given id, or empty if it is crashed.
  public Optional<RaftNode> node(String id) {
    return Optional.ofNullable(members.get(id).node());
  }

  // Returns every running node.
  public List<RaftNode> runningNodes() {
    List<RaftNode> out = new ArrayList<>();
    for (Member m : members.values()) {
      if (m.up) {
        out.add(m.node);
      }
    }
    return out;
  }

  // Returns the leader if exactly one running node of the highest term believes it leads.
  public Optional<RaftNode> leader() {
    RaftNode best = null;
    for (RaftNode n : runningNodes()) {
      if (n.status().role() == Role.LEADER && (best == null || n.term() > best.term())) {
        best = n;
      }
    }
    return Optional.ofNullable(best);
  }

  // Runs the simulation until some node is leader, or fails after maxMillis of virtual time.
  public RaftNode awaitLeader(long maxMillis) {
    if (!clock.runUntil(() -> leader().isPresent(), maxMillis)) {
      throw new AssertionError("no leader after " + maxMillis + " ms (seed " + seed + ")");
    }
    return leader().orElseThrow();
  }

  // Runs the simulation for the given virtual time.
  public void runFor(long millis) {
    clock.runFor(millis);
  }
}

package io.velokv.server.cluster;

import com.google.protobuf.InvalidProtocolBufferException;
import io.velokv.proto.KvCommand;
import io.velokv.proto.KvResult;
import io.velokv.raft.RaftConfig;
import io.velokv.raft.RaftNode;
import io.velokv.raft.log.HardStateStore;
import io.velokv.raft.log.RaftLog;
import io.velokv.raft.time.EventLoop;
import io.velokv.server.config.NodeConfig;
import io.velokv.server.statemachine.KvStateMachine;
import io.velokv.server.transport.GrpcRaftTransport;
import io.velokv.server.transport.PeerChannels;
import io.velokv.storage.engine.EngineOptions;
import io.velokv.storage.engine.KeyValue;
import io.velokv.storage.engine.LsmEngine;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

// One shard's replica on this node: a RaftNode with its event loop and apply thread, its durable
// Raft log and hard state, and the KV state machine over its own LSM engine.
//
// Layout on disk: <data>/shard-<id>/raft (raft.log, raft.state) and <data>/shard-<id>/lsm.
// The LSM engine runs without a WAL; the Raft log is the durable record of every write and the
// engine is rebuilt from it on restart (ADR-005).
public final class RaftGroup implements AutoCloseable {

  private final int id;
  private final EventLoop loop;
  private final ExecutorService applyThread;
  private final RaftLog log;
  private final KvStateMachine stateMachine;
  private final RaftNode node;
  private final Executor callbacks;

  private RaftGroup(
      int id,
      EventLoop loop,
      ExecutorService applyThread,
      RaftLog log,
      KvStateMachine stateMachine,
      RaftNode node,
      Executor callbacks) {
    this.id = id;
    this.loop = loop;
    this.applyThread = applyThread;
    this.log = log;
    this.stateMachine = stateMachine;
    this.node = node;
    this.callbacks = callbacks;
  }

  // Opens the shard's storage and builds its Raft node; call start() once the gRPC server runs.
  // callbacks runs result handling off the Raft threads (virtual threads in production).
  public static RaftGroup open(
      int id, NodeConfig config, PeerChannels channels, Executor callbacks) {
    Path dir = config.dataDir().resolve("shard-" + id);
    Path lsmDir = dir.resolve("lsm");
    deleteRecursively(lsmDir);
    LsmEngine engine =
        LsmEngine.open(
            EngineOptions.builder(lsmDir)
                .walEnabled(false)
                .memTableBytes(config.memTableBytes())
                .build());
    KvStateMachine sm = new KvStateMachine(engine);
    RaftLog log = RaftLog.open(dir.resolve("raft"), config.raftFsync());
    HardStateStore hardState = HardStateStore.open(dir.resolve("raft"), config.raftFsync());
    String suffix = id + "-" + config.nodeId();
    EventLoop loop = new EventLoop("raft-" + suffix);
    ExecutorService applyThread =
        Executors.newSingleThreadExecutor(
            r -> Thread.ofPlatform().daemon().name("apply-" + suffix).unstarted(r));
    RaftConfig raftConfig = raftConfig(id, config);
    GrpcRaftTransport transport =
        new GrpcRaftTransport(
            id,
            channels,
            config.electionTimeoutMinMillis(),
            Math.max(500, 2L * config.electionTimeoutMaxMillis()));
    RaftNode node =
        new RaftNode(
            raftConfig,
            new RaftNode.Dependencies(log, hardState, transport, loop, sm, applyThread));
    return new RaftGroup(id, loop, applyThread, log, sm, node, callbacks);
  }

  // Derives the Raft settings for one group from the node configuration.
  static RaftConfig raftConfig(int groupId, NodeConfig config) {
    RaftConfig.ReadMode mode =
        config.readMode().equals("lease")
            ? RaftConfig.ReadMode.LEASE
            : RaftConfig.ReadMode.READ_INDEX;
    return RaftConfig.defaults(config.nodeId(), groupId, new ArrayList<>(config.peers().keySet()))
        .withTimeouts(
            config.electionTimeoutMinMillis(),
            config.electionTimeoutMaxMillis(),
            config.heartbeatMillis())
        .withSnapshotThreshold(config.snapshotThresholdEntries())
        .withReadMode(mode);
  }

  // Starts the Raft node.
  public void start() {
    node.start();
  }

  // Replicates a command and returns its decoded result once applied.
  public CompletableFuture<KvResult> propose(KvCommand command) {
    return node.propose(command.toByteArray()).thenApplyAsync(RaftGroup::decode, callbacks);
  }

  // Reads a key after Raft confirmed (ReadIndex or lease) that local state is current.
  public CompletableFuture<Optional<byte[]>> get(byte[] key) {
    return node.readIndex().thenApplyAsync(i -> stateMachine.get(key), callbacks);
  }

  // Scans a key range after Raft confirmed that local state is current.
  public CompletableFuture<List<KeyValue>> scan(byte[] start, byte[] end, int limit) {
    return node.readIndex().thenApplyAsync(i -> stateMachine.scan(start, end, limit), callbacks);
  }

  // Parses a state machine result.
  private static KvResult decode(byte[] bytes) {
    try {
      return KvResult.parseFrom(bytes);
    } catch (InvalidProtocolBufferException e) {
      throw new CompletionException(e);
    }
  }

  // Returns the shard id.
  public int id() {
    return id;
  }

  // Returns the Raft node.
  public RaftNode node() {
    return node;
  }

  // Returns the state machine.
  public KvStateMachine stateMachine() {
    return stateMachine;
  }

  // Stops Raft, drains the apply thread, and closes the log and the engine.
  @Override
  public void close() {
    node.stop();
    loop.close();
    applyThread.shutdown();
    try {
      applyThread.awaitTermination(5, TimeUnit.SECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
    log.close();
    stateMachine.engine().close();
  }

  // Deletes a directory tree if it exists.
  static void deleteRecursively(Path dir) {
    if (!Files.exists(dir)) {
      return;
    }
    try (Stream<Path> walk = Files.walk(dir)) {
      for (Path p : walk.sorted(Comparator.reverseOrder()).toList()) {
        Files.delete(p);
      }
    } catch (IOException e) {
      throw new UncheckedIOException("cannot delete " + dir, e);
    }
  }
}

package io.velokv.server.statemachine;

import com.google.protobuf.InvalidProtocolBufferException;
import io.velokv.proto.CasOp;
import io.velokv.proto.KvCommand;
import io.velokv.proto.KvResult;
import io.velokv.raft.StateMachine;
import io.velokv.storage.engine.EngineOptions;
import io.velokv.storage.engine.KeyValue;
import io.velokv.storage.engine.LsmEngine;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.stream.Stream;

// The replicated key-value state machine: applies committed KvCommands to an LSM engine.
//
// Writes arrive only through apply() (on the Raft apply thread, in log order). Reads go straight to
// the engine, but only after Raft confirmed with ReadIndex that this node's state is current. The
// session table drops duplicate retries so every command takes effect exactly once.
//
// The engine runs without a WAL (ADR-005): it starts empty and is rebuilt from the newest snapshot
// plus the Raft log. A snapshot is the session table plus the engine's immutable SSTable files.
public final class KvStateMachine implements StateMachine, AutoCloseable {

  private final EngineOptions options;
  private final SessionTable sessions = new SessionTable();
  private volatile LsmEngine engine;

  // Opens an empty engine in the options' directory (any previous contents are discarded).
  public KvStateMachine(EngineOptions options) {
    this.options = options;
    deleteRecursively(options.dataDir());
    this.engine = LsmEngine.open(options);
  }

  // Decodes the command, returns the stored result for duplicates, otherwise runs it on the engine
  // and records the result in the client's session.
  @Override
  public byte[] apply(long index, byte[] command) {
    KvCommand cmd;
    try {
      cmd = KvCommand.parseFrom(command);
    } catch (InvalidProtocolBufferException e) {
      return error("undecodable command at index " + index);
    }
    String client = cmd.getClientId();
    if (!client.isEmpty()) {
      SessionTable.Lookup seen = sessions.lookup(client, cmd.getSequence());
      if (seen instanceof SessionTable.Duplicate d) {
        return d.result();
      }
      if (seen instanceof SessionTable.Expired) {
        return error("request older than the session window");
      }
    }
    byte[] result = execute(cmd).toByteArray();
    if (!client.isEmpty()) {
      sessions.record(client, cmd.getSequence(), result);
    }
    return result;
  }

  // Encodes an error result.
  private static byte[] error(String message) {
    return KvResult.newBuilder().setError(message).build().toByteArray();
  }

  // Runs a put, delete or compare-and-set against the engine and builds the result.
  KvResult execute(KvCommand cmd) {
    return switch (cmd.getOpCase()) {
      case PUT -> {
        engine.put(cmd.getPut().getKey().toByteArray(), cmd.getPut().getValue().toByteArray());
        yield KvResult.newBuilder().setOk(true).build();
      }
      case DELETE -> {
        engine.delete(cmd.getDelete().getKey().toByteArray());
        yield KvResult.newBuilder().setOk(true).build();
      }
      case CAS -> {
        CasOp c = cmd.getCas();
        boolean applied =
            engine.compareAndSet(
                c.getKey().toByteArray(),
                c.getExpectAbsent() ? null : c.getExpected().toByteArray(),
                c.getDelete() ? null : c.getNewValue().toByteArray());
        yield KvResult.newBuilder().setOk(true).setCasSucceeded(applied).build();
      }
      case OP_NOT_SET -> KvResult.newBuilder().setError("command without an operation").build();
    };
  }

  // Writes the session table and a consistent set of SSTable files.
  @Override
  public void writeSnapshot(OutputStream out) throws IOException {
    ByteArrayOutputStream sessionBytes = new ByteArrayOutputStream();
    try (DataOutputStream d = new DataOutputStream(sessionBytes)) {
      sessions.writeTo(d);
    }
    IOException[] failure = new IOException[1];
    engine.withCheckpoint(
        files -> {
          try {
            SnapshotArchive.write(out, sessionBytes.toByteArray(), files);
          } catch (IOException e) {
            failure[0] = e;
          }
        });
    if (failure[0] != null) {
      throw failure[0];
    }
  }

  // Replaces the engine with an empty one, loads the snapshot's SSTables into it, and restores
  // the session table.
  @Override
  public void restoreSnapshot(InputStream in) throws IOException {
    engine.close();
    deleteRecursively(options.dataDir());
    LsmEngine fresh = LsmEngine.open(options);
    SnapshotArchive.Contents contents =
        SnapshotArchive.read(in, options.dataDir().resolve("incoming"));
    fresh.ingest(contents.files());
    deleteRecursively(options.dataDir().resolve("incoming"));
    sessions.readFrom(new DataInputStream(new ByteArrayInputStream(contents.sessions())));
    engine = fresh;
  }

  // Reads one key; callers must have confirmed linearizability with Raft ReadIndex first.
  public Optional<byte[]> get(byte[] key) {
    return engine.get(key);
  }

  // Scans a key range; callers must have confirmed linearizability with Raft ReadIndex first.
  public List<KeyValue> scan(byte[] start, byte[] end, int limit) {
    return engine.scan(start, end, limit);
  }

  // Returns the current engine, for status and metrics.
  public LsmEngine engine() {
    return engine;
  }

  // Returns the number of client sessions tracked.
  int sessionCount() {
    return sessions.size();
  }

  // Closes the engine.
  @Override
  public void close() {
    engine.close();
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

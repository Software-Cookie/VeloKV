package io.velokv.server.statemachine;

import com.google.protobuf.InvalidProtocolBufferException;
import io.velokv.proto.CasOp;
import io.velokv.proto.KvCommand;
import io.velokv.proto.KvResult;
import io.velokv.raft.StateMachine;
import io.velokv.storage.engine.KeyValue;
import io.velokv.storage.engine.LsmEngine;
import java.util.List;
import java.util.Optional;

// The replicated key-value state machine: applies committed KvCommands to an LSM engine.
//
// Writes arrive only through apply() (on the Raft apply thread, in log order). Reads go straight to
// the engine, but only after Raft confirmed with ReadIndex that this node's state is current. The
// session table drops duplicate retries so every command takes effect exactly once.
public final class KvStateMachine implements StateMachine {

  private final LsmEngine engine;
  private final SessionTable sessions = new SessionTable();

  // Wraps an open engine (opened without a WAL: the Raft log is the write-ahead log, ADR-005).
  public KvStateMachine(LsmEngine engine) {
    this.engine = engine;
  }

  // Decodes the command, returns the stored result for duplicates, otherwise runs it on the engine
  // and records the result in the client's session.
  @Override
  public byte[] apply(long index, byte[] command) {
    KvCommand cmd;
    try {
      cmd = KvCommand.parseFrom(command);
    } catch (InvalidProtocolBufferException e) {
      return KvResult.newBuilder()
          .setError("undecodable command at index " + index)
          .build()
          .toByteArray();
    }
    String client = cmd.getClientId();
    if (!client.isEmpty()) {
      SessionTable.Lookup seen = sessions.lookup(client, cmd.getSequence());
      if (seen instanceof SessionTable.Duplicate d) {
        return d.result();
      }
      if (seen instanceof SessionTable.Expired) {
        return KvResult.newBuilder()
            .setError("request older than the session window")
            .build()
            .toByteArray();
      }
    }
    byte[] result = execute(cmd).toByteArray();
    if (!client.isEmpty()) {
      sessions.record(client, cmd.getSequence(), result);
    }
    return result;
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

  // Reads one key; callers must have confirmed linearizability with Raft ReadIndex first.
  public Optional<byte[]> get(byte[] key) {
    return engine.get(key);
  }

  // Scans a key range; callers must have confirmed linearizability with Raft ReadIndex first.
  public List<KeyValue> scan(byte[] start, byte[] end, int limit) {
    return engine.scan(start, end, limit);
  }

  // Returns the engine, for status and snapshots.
  public LsmEngine engine() {
    return engine;
  }

  // Returns the number of client sessions tracked.
  int sessionCount() {
    return sessions.size();
  }
}

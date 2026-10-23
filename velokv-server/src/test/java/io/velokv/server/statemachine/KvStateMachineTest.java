package io.velokv.server.statemachine;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.ByteString;
import io.velokv.proto.CasOp;
import io.velokv.proto.DeleteOp;
import io.velokv.proto.KvCommand;
import io.velokv.proto.KvResult;
import io.velokv.proto.PutOp;
import io.velokv.storage.engine.EngineOptions;
import io.velokv.storage.engine.LsmEngine;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.nio.file.Path;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class KvStateMachineTest {

  @TempDir Path dir;
  private LsmEngine engine;
  private KvStateMachine sm;

  @BeforeEach
  void open() {
    engine = LsmEngine.open(EngineOptions.builder(dir).walEnabled(false).build());
    sm = new KvStateMachine(engine);
  }

  @AfterEach
  void close() {
    engine.close();
  }

  // Builds a put command.
  private static byte[] put(String client, long seq, String k, String v) {
    return KvCommand.newBuilder()
        .setClientId(client)
        .setSequence(seq)
        .setPut(
            PutOp.newBuilder()
                .setKey(ByteString.copyFromUtf8(k))
                .setValue(ByteString.copyFromUtf8(v)))
        .build()
        .toByteArray();
  }

  // Builds a CAS command that requires the key to be absent.
  private static byte[] casAbsent(String client, long seq, String k, String v) {
    return KvCommand.newBuilder()
        .setClientId(client)
        .setSequence(seq)
        .setCas(
            CasOp.newBuilder()
                .setKey(ByteString.copyFromUtf8(k))
                .setExpectAbsent(true)
                .setNewValue(ByteString.copyFromUtf8(v)))
        .build()
        .toByteArray();
  }

  // Applies a command and parses the result.
  private KvResult apply(long index, byte[] cmd) throws Exception {
    return KvResult.parseFrom(sm.apply(index, cmd));
  }

  @Test
  void appliesPutDeleteAndCas() throws Exception {
    assertThat(apply(1, put("c", 1, "k", "v")).getOk()).isTrue();
    assertThat(sm.get(ByteString.copyFromUtf8("k").toByteArray())).isPresent();
    assertThat(apply(2, casAbsent("c", 2, "k", "x")).getCasSucceeded()).isFalse();
    byte[] del =
        KvCommand.newBuilder()
            .setClientId("c")
            .setSequence(3)
            .setDelete(DeleteOp.newBuilder().setKey(ByteString.copyFromUtf8("k")))
            .build()
            .toByteArray();
    assertThat(apply(3, del).getOk()).isTrue();
    assertThat(apply(4, casAbsent("c", 4, "k", "x")).getCasSucceeded()).isTrue();
    assertThat(sm.scan(new byte[0], new byte[0], 10)).hasSize(1);
    assertThat(sm.engine()).isSameAs(engine);
  }

  @Test
  void retriesWithTheSameIdAreAppliedOnce() throws Exception {
    byte[] cas = casAbsent("client-a", 7, "lock", "owner-1");
    assertThat(apply(1, cas).getCasSucceeded()).isTrue();
    // The retry returns the original answer, even though running CAS again would now fail.
    assertThat(apply(2, cas).getCasSucceeded()).isTrue();
    assertThat(apply(3, casAbsent("client-b", 1, "lock", "owner-2")).getCasSucceeded()).isFalse();
    assertThat(sm.sessionCount()).isEqualTo(2);
    // Commands without a client id are not de-duplicated.
    assertThat(apply(4, put("", 0, "anon", "1")).getOk()).isTrue();
    assertThat(sm.sessionCount()).isEqualTo(2);
  }

  @Test
  void rejectsGarbageAndEmptyCommands() throws Exception {
    assertThat(apply(1, new byte[] {(byte) 0xFF, 0x01}).getError()).contains("undecodable");
    assertThat(
            apply(2, KvCommand.newBuilder().setClientId("c").setSequence(1).build().toByteArray())
                .getError())
        .contains("without an operation");
  }

  @Test
  void sessionWindowExpiresOldSequencesAndSurvivesSerialization() throws Exception {
    SessionTable t = new SessionTable();
    assertThat(t.lookup("c", 1)).isInstanceOf(SessionTable.New.class);
    for (long s = 1; s <= SessionTable.WINDOW + 10; s++) {
      t.record("c", s, new byte[] {(byte) s});
    }
    assertThat(t.lookup("c", 5)).isInstanceOf(SessionTable.Expired.class);
    assertThat(t.lookup("c", SessionTable.WINDOW + 10)).isInstanceOf(SessionTable.Duplicate.class);
    assertThat(t.lookup("c", SessionTable.WINDOW + 11)).isInstanceOf(SessionTable.New.class);
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    try (DataOutputStream out = new DataOutputStream(bytes)) {
      t.writeTo(out);
    }
    SessionTable copy = new SessionTable();
    copy.readFrom(new DataInputStream(new ByteArrayInputStream(bytes.toByteArray())));
    assertThat(copy.size()).isEqualTo(1);
    assertThat(copy.lookup("c", SessionTable.WINDOW + 10))
        .isInstanceOf(SessionTable.Duplicate.class);
    for (int i = 0; i < SessionTable.MAX_CLIENTS + 5; i++) {
      copy.record("client-" + i, 1, new byte[0]);
    }
    assertThat(copy.size()).isEqualTo(SessionTable.MAX_CLIENTS);
  }
}

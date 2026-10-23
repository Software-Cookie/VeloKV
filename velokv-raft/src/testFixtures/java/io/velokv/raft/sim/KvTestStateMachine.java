package io.velokv.raft.sim;

import io.velokv.raft.StateMachine;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

// A small deterministic key-value state machine for Raft tests: PUT and CAS on string keys, with
// per-client sessions so a retried command (same client id and sequence) is applied only once.
// It also records the order of applied indexes so tests can compare members.
public final class KvTestStateMachine implements StateMachine {

  static final byte PUT = 1;
  static final byte CAS = 2;

  private final Map<String, String> data = new TreeMap<>();
  private final Map<String, Map<Long, String>> sessions = new HashMap<>();
  private final List<Long> appliedIndexes = new ArrayList<>();

  // Encodes a PUT command.
  public static byte[] put(String clientId, long seq, String key, String value) {
    return encode(PUT, clientId, seq, key, value, null);
  }

  // Encodes a CAS command; expected == null means "key must be absent".
  public static byte[] cas(String clientId, long seq, String key, String expected, String value) {
    return encode(CAS, clientId, seq, key, value, expected);
  }

  // Serializes a command.
  private static byte[] encode(
      byte op, String clientId, long seq, String key, String value, String expected) {
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    try (DataOutputStream out = new DataOutputStream(bytes)) {
      out.writeByte(op);
      out.writeUTF(clientId);
      out.writeLong(seq);
      out.writeUTF(key);
      out.writeUTF(value);
      out.writeBoolean(expected != null);
      out.writeUTF(expected == null ? "" : expected);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    return bytes.toByteArray();
  }

  // Applies a command once per (client, sequence) and returns "OK", "TRUE" or "FALSE".
  @Override
  public synchronized byte[] apply(long index, byte[] command) {
    appliedIndexes.add(index);
    try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(command))) {
      byte op = in.readByte();
      String client = in.readUTF();
      long seq = in.readLong();
      String key = in.readUTF();
      String value = in.readUTF();
      boolean hasExpected = in.readBoolean();
      String expected = in.readUTF();
      Map<Long, String> session = sessions.computeIfAbsent(client, c -> new HashMap<>());
      String cached = session.get(seq);
      if (cached != null) {
        return cached.getBytes(StandardCharsets.UTF_8);
      }
      String result;
      if (op == PUT) {
        data.put(key, value);
        result = "OK";
      } else {
        String current = data.get(key);
        boolean ok = hasExpected ? expected.equals(current) : current == null;
        if (ok) {
          data.put(key, value);
        }
        result = ok ? "TRUE" : "FALSE";
      }
      session.put(seq, result);
      return result.getBytes(StandardCharsets.UTF_8);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  // Returns the current value of a key, or null.
  public synchronized String get(String key) {
    return data.get(key);
  }

  // Returns a copy of all data.
  public synchronized Map<String, String> data() {
    return new TreeMap<>(data);
  }

  // Returns the log indexes applied so far, in order.
  public synchronized List<Long> appliedIndexes() {
    return List.copyOf(appliedIndexes);
  }
}

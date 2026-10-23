package io.velokv.server.statemachine;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.TreeMap;

// Client sessions for exactly-once semantics (Raft thesis section 6.3).
//
// A client tags each write with (clientId, sequence) and reuses the tag when it retries. The state
// machine remembers the result of recent sequences per client: a retry of a command that already
// committed returns the stored result instead of applying it again. Without this, a retried CAS or
// a put that raced with a leader change could be applied twice.
//
// Clients may have several requests in flight, so each session keeps a window of the latest
// WINDOW results rather than only the last one. A sequence older than the window is reported as
// expired. At most MAX_CLIENTS sessions are kept, evicting the least recently used. Everything here
// is driven only by the order of applied commands, so all replicas evict identically.
final class SessionTable {

  static final int WINDOW = 1024;
  static final int MAX_CLIENTS = 10_000;

  // Outcome of looking up a (client, sequence) pair.
  sealed interface Lookup permits New, Duplicate, Expired {}

  // Never seen: apply it.
  record New() implements Lookup {}

  // Already applied: return the stored result.
  record Duplicate(byte[] result) implements Lookup {}

  // Older than the session window: the result is no longer known.
  record Expired() implements Lookup {}

  private final LinkedHashMap<String, TreeMap<Long, byte[]>> sessions =
      new LinkedHashMap<>(16, 0.75f, true) {
        // Evicts the least recently used client once the table is full.
        @Override
        protected boolean removeEldestEntry(Map.Entry<String, TreeMap<Long, byte[]>> eldest) {
          return size() > MAX_CLIENTS;
        }
      };

  // Classifies a request as new, a duplicate (with its stored result) or expired.
  Lookup lookup(String clientId, long sequence) {
    TreeMap<Long, byte[]> results = sessions.get(clientId);
    if (results == null) {
      return new New();
    }
    byte[] cached = results.get(sequence);
    if (cached != null) {
      return new Duplicate(cached);
    }
    if (results.size() >= WINDOW && sequence < results.firstKey()) {
      return new Expired();
    }
    return new New();
  }

  // Records the result for this client and sequence, trimming the window.
  void record(String clientId, long sequence, byte[] result) {
    TreeMap<Long, byte[]> results = sessions.computeIfAbsent(clientId, c -> new TreeMap<>());
    results.put(sequence, result);
    while (results.size() > WINDOW) {
      results.pollFirstEntry();
    }
  }

  // Returns the number of tracked clients.
  int size() {
    return sessions.size();
  }

  // Writes every session (in LRU order) for a snapshot.
  void writeTo(DataOutputStream out) throws IOException {
    out.writeInt(sessions.size());
    for (Map.Entry<String, TreeMap<Long, byte[]>> s : sessions.entrySet()) {
      out.writeUTF(s.getKey());
      out.writeInt(s.getValue().size());
      for (Map.Entry<Long, byte[]> r : s.getValue().entrySet()) {
        out.writeLong(r.getKey());
        out.writeInt(r.getValue().length);
        out.write(r.getValue());
      }
    }
  }

  // Replaces all sessions with the ones read from a snapshot.
  void readFrom(DataInputStream in) throws IOException {
    sessions.clear();
    int clients = in.readInt();
    for (int i = 0; i < clients; i++) {
      String id = in.readUTF();
      int count = in.readInt();
      TreeMap<Long, byte[]> results = new TreeMap<>();
      for (int j = 0; j < count; j++) {
        long seq = in.readLong();
        byte[] r = new byte[in.readInt()];
        in.readFully(r);
        results.put(seq, r);
      }
      sessions.put(id, results);
    }
  }
}

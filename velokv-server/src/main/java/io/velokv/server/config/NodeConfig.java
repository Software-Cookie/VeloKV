package io.velokv.server.config;

import java.io.IOException;
import java.io.Reader;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;

// Settings for one VeloKV node. Values come from a properties file and can be overridden by
// environment variables: property "grpc.port" is overridden by VELOKV_GRPC_PORT, and so on.
//
// peers lists every member of the cluster as "id@host:port" (the node's own entry is allowed and
// ignored), e.g. "n1@node1:9091,n2@node2:9091,n3@node3:9091".
public record NodeConfig(
    String nodeId,
    String advertiseHost,
    int grpcPort,
    int metricsPort,
    Path dataDir,
    Map<String, String> peers,
    int shards,
    int virtualNodes,
    boolean standalone,
    boolean raftFsync,
    String readMode,
    long memTableBytes,
    long snapshotThresholdEntries,
    int electionTimeoutMinMillis,
    int electionTimeoutMaxMillis,
    int heartbeatMillis) {

  public NodeConfig {
    peers = Map.copyOf(peers);
  }

  // Loads settings from the properties file (if given) and applies VELOKV_ environment overrides.
  public static NodeConfig load(Path file) {
    Properties props = new Properties();
    if (file != null) {
      try (Reader r = Files.newBufferedReader(file)) {
        props.load(r);
      } catch (IOException e) {
        throw new UncheckedIOException("cannot read config " + file, e);
      }
    }
    return fromProperties(props, System.getenv());
  }

  // Builds a config from properties with environment overrides; separated for testing.
  public static NodeConfig fromProperties(Properties props, Map<String, String> env) {
    Lookup in = new Lookup(props, env);
    String nodeId = in.get("node.id", "n1");
    Map<String, String> peers = parsePeers(in.get("peers", ""), nodeId);
    NodeConfig c =
        new NodeConfig(
            nodeId,
            in.get("advertise.host", "localhost"),
            Integer.parseInt(in.get("grpc.port", "9091")),
            Integer.parseInt(in.get("metrics.port", "9100")),
            Path.of(in.get("data.dir", "./data/" + nodeId)),
            peers,
            Integer.parseInt(in.get("shards", "4")),
            Integer.parseInt(in.get("vnodes", "128")),
            Boolean.parseBoolean(in.get("standalone", "false")),
            Boolean.parseBoolean(in.get("raft.fsync", "true")),
            in.get("read.mode", "readindex").toLowerCase(Locale.ROOT),
            Long.parseLong(in.get("memtable.size.mb", "4")) * 1024 * 1024,
            Long.parseLong(in.get("snapshot.threshold", "10000")),
            Integer.parseInt(in.get("raft.election.min.ms", "150")),
            Integer.parseInt(in.get("raft.election.max.ms", "300")),
            Integer.parseInt(in.get("raft.heartbeat.ms", "50")));
    c.validate();
    return c;
  }

  // Parses "id@host:port,..." into an ordered map, skipping this node's own entry.
  static Map<String, String> parsePeers(String text, String selfId) {
    Map<String, String> peers = new LinkedHashMap<>();
    for (String part : text.split(",")) {
      String p = part.trim();
      if (p.isEmpty()) {
        continue;
      }
      int at = p.indexOf('@');
      if (at <= 0 || at == p.length() - 1) {
        throw new IllegalArgumentException("peer must look like id@host:port, got: " + p);
      }
      String id = p.substring(0, at);
      if (!id.equals(selfId)) {
        peers.put(id, p.substring(at + 1));
      }
    }
    return peers;
  }

  // Throws a clear error if a setting is missing or invalid.
  public void validate() {
    if (nodeId.isBlank()) {
      throw new IllegalArgumentException("node.id must not be empty");
    }
    if (grpcPort < 0 || grpcPort > 65535 || metricsPort < 0 || metricsPort > 65535) {
      throw new IllegalArgumentException("ports must be between 0 and 65535");
    }
    if (shards < 1 || virtualNodes < 1) {
      throw new IllegalArgumentException("shards and vnodes must be at least 1");
    }
    if (!readMode.equals("readindex") && !readMode.equals("lease")) {
      throw new IllegalArgumentException("read.mode must be readindex or lease");
    }
    if (electionTimeoutMinMillis <= heartbeatMillis
        || electionTimeoutMaxMillis <= electionTimeoutMinMillis) {
      throw new IllegalArgumentException("need heartbeat < election min < election max");
    }
  }

  // Returns the address other nodes and clients use to reach this node.
  public String advertiseAddress() {
    return advertiseHost + ":" + grpcPort;
  }

  // Returns every cluster member (this node first) as id -> address.
  public Map<String, String> members() {
    Map<String, String> all = new LinkedHashMap<>();
    all.put(nodeId, advertiseAddress());
    all.putAll(peers);
    return all;
  }

  // Reads a property, letting an environment variable with the VELOKV_ prefix override it.
  private record Lookup(Properties props, Map<String, String> env) {
    // Returns the environment override if set, otherwise the property or the fallback.
    String get(String key, String fallback) {
      String envKey = "VELOKV_" + key.toUpperCase(Locale.ROOT).replace('.', '_');
      String fromEnv = env.get(envKey);
      if (fromEnv != null && !fromEnv.isBlank()) {
        return fromEnv.trim();
      }
      return props.getProperty(key, fallback).trim();
    }
  }
}

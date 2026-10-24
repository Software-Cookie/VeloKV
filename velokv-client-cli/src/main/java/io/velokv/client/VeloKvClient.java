package io.velokv.client;

import com.google.protobuf.ByteString;
import io.grpc.StatusRuntimeException;
import io.velokv.proto.AdminServiceGrpc;
import io.velokv.proto.CasRequest;
import io.velokv.proto.ClusterConfigRequest;
import io.velokv.proto.ClusterConfigResponse;
import io.velokv.proto.ClusterStatusRequest;
import io.velokv.proto.ClusterStatusResponse;
import io.velokv.proto.DeleteRequest;
import io.velokv.proto.GetRequest;
import io.velokv.proto.GetResponse;
import io.velokv.proto.KeyValue;
import io.velokv.proto.PutRequest;
import io.velokv.proto.RequestHeader;
import io.velokv.proto.ScanRequest;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

// Client library for VeloKV. It routes every key to the leader of its shard (ShardRouter), follows
// redirects, and retries transient failures. Each write carries this client's id and a fresh
// sequence number that stays the same across its retries, so the cluster applies it exactly once.
// Thread-safe: one client can be shared by many threads.
public final class VeloKvClient implements AutoCloseable {

  private static final Comparator<byte[]> UNSIGNED = Arrays::compareUnsigned;

  private final ShardRouter router;
  private final Duration timeout;
  private final String clientId = UUID.randomUUID().toString();
  private final AtomicLong sequence = new AtomicLong();

  private VeloKvClient(ShardRouter router, Duration timeout) {
    this.router = router;
    this.timeout = timeout;
  }

  // Connects to a cluster given one or more seed addresses (host:port), separated by commas.
  public static VeloKvClient connect(String addresses, Duration timeout) {
    List<String> seeds = new ArrayList<>();
    for (String a : addresses.split(",")) {
      if (!a.isBlank()) {
        seeds.add(a.trim());
      }
    }
    return new VeloKvClient(new ShardRouter(seeds, timeout), timeout);
  }

  // Builds a header with a fresh sequence number for one logical write; shard -1 lets the router
  // fill in the real shard per attempt.
  private RequestHeader header(long seq, int shard) {
    return RequestHeader.newBuilder()
        .setClientId(clientId)
        .setSequence(seq)
        .setShardId(shard)
        .build();
  }

  // Stores a value.
  public void put(byte[] key, byte[] value) {
    long seq = sequence.incrementAndGet();
    router.call(
        key,
        -1,
        (stub, shard) ->
            stub.put(
                PutRequest.newBuilder()
                    .setHeader(header(seq, shard))
                    .setKey(ByteString.copyFrom(key))
                    .setValue(ByteString.copyFrom(value))
                    .build()));
  }

  // Returns the value for a key if present (a linearizable read on the shard leader).
  public Optional<byte[]> get(byte[] key) {
    GetResponse r =
        router.call(
            key,
            -1,
            (stub, shard) ->
                stub.get(
                    GetRequest.newBuilder()
                        .setKey(ByteString.copyFrom(key))
                        .setShardId(shard)
                        .build()));
    return r.getFound() ? Optional.of(r.getValue().toByteArray()) : Optional.empty();
  }

  // Deletes a key.
  public void delete(byte[] key) {
    long seq = sequence.incrementAndGet();
    router.call(
        key,
        -1,
        (stub, shard) ->
            stub.delete(
                DeleteRequest.newBuilder()
                    .setHeader(header(seq, shard))
                    .setKey(ByteString.copyFrom(key))
                    .build()));
  }

  // Returns up to limit entries with start <= key < end (empty end = no upper bound). Keys are
  // hash-sharded, so every shard is asked for its first `limit` matches and the results are merged.
  public List<KeyValue> scan(byte[] start, byte[] end, int limit) {
    List<KeyValue> all = new ArrayList<>();
    for (int s = 0; s < router.shardCount(); s++) {
      final int shard = s;
      all.addAll(
          router
              .call(
                  null,
                  shard,
                  (stub, sh) ->
                      stub.scan(
                          ScanRequest.newBuilder()
                              .setStartKey(ByteString.copyFrom(start))
                              .setEndKey(ByteString.copyFrom(end))
                              .setLimit(limit)
                              .setShardId(sh)
                              .build()))
              .getEntriesList());
    }
    all.sort(Comparator.comparing(kv -> kv.getKey().toByteArray(), UNSIGNED));
    return all.size() > limit ? List.copyOf(all.subList(0, limit)) : all;
  }

  // Compare-and-set; expected == null means "must be absent", newValue == null deletes.
  public boolean cas(byte[] key, byte[] expected, byte[] newValue) {
    long seq = sequence.incrementAndGet();
    return router.call(
        key,
        -1,
        (stub, shard) -> {
          CasRequest.Builder b =
              CasRequest.newBuilder()
                  .setHeader(header(seq, shard))
                  .setKey(ByteString.copyFrom(key));
          if (expected == null) {
            b.setExpectAbsent(true);
          } else {
            b.setExpected(ByteString.copyFrom(expected));
          }
          if (newValue == null) {
            b.setDelete(true);
          } else {
            b.setNewValue(ByteString.copyFrom(newValue));
          }
          return stub.cas(b.build()).getSucceeded();
        });
  }

  // Returns live status of the first seed node.
  public ClusterStatusResponse status() {
    return status(router.firstSeed());
  }

  // Returns live status of the node at the given address. If the node that answered advertises a
  // different address, the channel is talking to a stale IP (the host moved); the channel is
  // rebuilt, which forces a fresh DNS lookup, and the call is retried once.
  public ClusterStatusResponse status(String address) {
    ClusterStatusResponse r = statusOnce(address);
    if (!r.getAddress().isEmpty() && !r.getAddress().equals(address)) {
      router.resetChannel(address);
      r = statusOnce(address);
    }
    return r;
  }

  // Calls ClusterStatus once on the channel for the address.
  private ClusterStatusResponse statusOnce(String address) {
    return AdminServiceGrpc.newBlockingStub(router.channel(address))
        .withDeadlineAfter(timeout.toMillis(), TimeUnit.MILLISECONDS)
        .clusterStatus(ClusterStatusRequest.getDefaultInstance());
  }

  // Returns routing information from the first seed node.
  public ClusterConfigResponse config() {
    return AdminServiceGrpc.newBlockingStub(router.channel(router.firstSeed()))
        .withDeadlineAfter(timeout.toMillis(), TimeUnit.MILLISECONDS)
        .clusterConfig(ClusterConfigRequest.getDefaultInstance());
  }

  // Returns every node address the client has learned about.
  public List<String> knownAddresses() {
    return router.addresses();
  }

  // Returns a short human-readable reason for a failed call.
  public static String describe(StatusRuntimeException e) {
    String d = e.getStatus().getDescription();
    return e.getStatus().getCode() + (d == null ? "" : ": " + d);
  }

  // Closes every channel.
  @Override
  public void close() {
    router.close();
  }
}

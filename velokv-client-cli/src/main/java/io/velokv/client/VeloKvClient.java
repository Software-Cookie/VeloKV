package io.velokv.client;

import com.google.protobuf.ByteString;
import io.grpc.ManagedChannel;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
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
import io.velokv.proto.KvServiceGrpc;
import io.velokv.proto.PutRequest;
import io.velokv.proto.RequestHeader;
import io.velokv.proto.ScanRequest;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

// Client library for VeloKV over gRPC. Every call carries a deadline. Writes carry this client's
// id and a fresh sequence number; a retry of the same write reuses them, so the server applies it
// at most once.
public final class VeloKvClient implements AutoCloseable {

  private final ManagedChannel channel;
  private final Duration timeout;
  private final String clientId = UUID.randomUUID().toString();
  private final AtomicLong sequence = new AtomicLong();

  private VeloKvClient(ManagedChannel channel, Duration timeout) {
    this.channel = channel;
    this.timeout = timeout;
  }

  // Connects to one server address (host:port) with the given per-call timeout.
  public static VeloKvClient connect(String address, Duration timeout) {
    ManagedChannel ch = NettyChannelBuilder.forTarget(address).usePlaintext().build();
    return new VeloKvClient(ch, timeout);
  }

  // Returns a stub for the KV API with this call's deadline.
  private KvServiceGrpc.KvServiceBlockingStub kv() {
    return KvServiceGrpc.newBlockingStub(channel)
        .withDeadlineAfter(timeout.toMillis(), TimeUnit.MILLISECONDS);
  }

  // Returns a stub for the admin API with this call's deadline.
  private AdminServiceGrpc.AdminServiceBlockingStub admin() {
    return AdminServiceGrpc.newBlockingStub(channel)
        .withDeadlineAfter(timeout.toMillis(), TimeUnit.MILLISECONDS);
  }

  // Builds a header with a fresh sequence number for one logical write.
  private RequestHeader header() {
    return RequestHeader.newBuilder()
        .setClientId(clientId)
        .setSequence(sequence.incrementAndGet())
        .setShardId(-1)
        .build();
  }

  // Stores a value.
  public void put(byte[] key, byte[] value) {
    kv().put(
            PutRequest.newBuilder()
                .setHeader(header())
                .setKey(ByteString.copyFrom(key))
                .setValue(ByteString.copyFrom(value))
                .build());
  }

  // Returns the value for a key if present.
  public Optional<byte[]> get(byte[] key) {
    GetResponse r =
        kv().get(GetRequest.newBuilder().setKey(ByteString.copyFrom(key)).setShardId(-1).build());
    return r.getFound() ? Optional.of(r.getValue().toByteArray()) : Optional.empty();
  }

  // Deletes a key.
  public void delete(byte[] key) {
    kv().delete(
            DeleteRequest.newBuilder()
                .setHeader(header())
                .setKey(ByteString.copyFrom(key))
                .build());
  }

  // Returns up to limit entries with start <= key < end (empty end = no upper bound).
  public List<KeyValue> scan(byte[] start, byte[] end, int limit) {
    return kv().scan(
            ScanRequest.newBuilder()
                .setStartKey(ByteString.copyFrom(start))
                .setEndKey(ByteString.copyFrom(end))
                .setLimit(limit)
                .setShardId(-1)
                .build())
        .getEntriesList();
  }

  // Compare-and-set; expected == null means "must be absent", newValue == null deletes.
  public boolean cas(byte[] key, byte[] expected, byte[] newValue) {
    CasRequest.Builder b =
        CasRequest.newBuilder().setHeader(header()).setKey(ByteString.copyFrom(key));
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
    return kv().cas(b.build()).getSucceeded();
  }

  // Returns live status of the node this client is connected to.
  public ClusterStatusResponse status() {
    return admin().clusterStatus(ClusterStatusRequest.getDefaultInstance());
  }

  // Returns routing information from the node this client is connected to.
  public ClusterConfigResponse config() {
    return admin().clusterConfig(ClusterConfigRequest.getDefaultInstance());
  }

  // Returns a short human-readable reason for a failed call.
  public static String describe(StatusRuntimeException e) {
    String d = e.getStatus().getDescription();
    return e.getStatus().getCode() + (d == null ? "" : ": " + d);
  }

  // Closes the channel.
  @Override
  public void close() {
    channel.shutdownNow();
    try {
      channel.awaitTermination(2, TimeUnit.SECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }
}

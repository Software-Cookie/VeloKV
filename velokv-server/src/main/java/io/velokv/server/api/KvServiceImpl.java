package io.velokv.server.api;

import com.google.protobuf.ByteString;
import io.grpc.Context;
import io.grpc.Deadline;
import io.grpc.stub.StreamObserver;
import io.velokv.proto.CasRequest;
import io.velokv.proto.CasResponse;
import io.velokv.proto.DeleteRequest;
import io.velokv.proto.DeleteResponse;
import io.velokv.proto.GetRequest;
import io.velokv.proto.GetResponse;
import io.velokv.proto.KvServiceGrpc;
import io.velokv.proto.PutRequest;
import io.velokv.proto.PutResponse;
import io.velokv.proto.RequestHeader;
import io.velokv.proto.ScanRequest;
import io.velokv.proto.ScanResponse;
import io.velokv.storage.engine.KeyValue;
import io.velokv.storage.engine.LsmEngine;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.function.Supplier;

// gRPC implementation of the client API. It validates input, forwards to the backend, applies the
// call's deadline to the returned future, and turns failures into gRPC status codes.
public final class KvServiceImpl extends KvServiceGrpc.KvServiceImplBase {

  // Largest SCAN page a single request may ask for.
  static final int MAX_SCAN_LIMIT = 10_000;

  private final KvBackend backend;
  private final RequestObserver observer;

  // Receives timing and outcome of every request, used for metrics.
  public interface RequestObserver {
    // Called once per finished request.
    void onRequest(String operation, long nanos, boolean success);

    // An observer that ignores everything.
    RequestObserver NONE = (op, nanos, ok) -> {};
  }

  // Creates the service on top of a backend.
  public KvServiceImpl(KvBackend backend, RequestObserver observer) {
    this.backend = backend;
    this.observer = observer;
  }

  // Validates the request, stores the value, and replies OK.
  @Override
  public void put(PutRequest req, StreamObserver<PutResponse> obs) {
    respond(
        "put",
        obs,
        () -> {
          byte[] key = req.getKey().toByteArray();
          byte[] value = req.getValue().toByteArray();
          LsmEngine.validateSizes(key, value);
          return backend.put(writeId(req.getHeader()), key, value);
        },
        v -> PutResponse.getDefaultInstance());
  }

  // Reads the key and replies with the value or a not-found flag.
  @Override
  public void get(GetRequest req, StreamObserver<GetResponse> obs) {
    respond(
        "get",
        obs,
        () -> {
          byte[] key = req.getKey().toByteArray();
          LsmEngine.validateSizes(key, new byte[0]);
          return backend.get(req.hasShardId() ? req.getShardId() : -1, key);
        },
        v ->
            v.map(
                    b ->
                        GetResponse.newBuilder()
                            .setFound(true)
                            .setValue(ByteString.copyFrom(b))
                            .build())
                .orElse(GetResponse.newBuilder().setFound(false).build()));
  }

  // Deletes the key and replies OK.
  @Override
  public void delete(DeleteRequest req, StreamObserver<DeleteResponse> obs) {
    respond(
        "delete",
        obs,
        () -> {
          byte[] key = req.getKey().toByteArray();
          LsmEngine.validateSizes(key, new byte[0]);
          return backend.delete(writeId(req.getHeader()), key);
        },
        v -> DeleteResponse.getDefaultInstance());
  }

  // Returns up to limit live entries between start and end keys from one shard.
  @Override
  public void scan(ScanRequest req, StreamObserver<ScanResponse> obs) {
    respond(
        "scan",
        obs,
        () -> {
          int limit = req.getLimit() == 0 ? 100 : req.getLimit();
          if (limit > MAX_SCAN_LIMIT) {
            throw new IllegalArgumentException("limit must be at most " + MAX_SCAN_LIMIT);
          }
          return backend.scan(
              req.hasShardId() ? req.getShardId() : -1,
              req.getStartKey().toByteArray(),
              req.getEndKey().toByteArray(),
              limit);
        },
        list -> {
          ScanResponse.Builder b = ScanResponse.newBuilder();
          for (KeyValue kv : list) {
            b.addEntriesBuilder()
                .setKey(ByteString.copyFrom(kv.key()))
                .setValue(ByteString.copyFrom(kv.value()));
          }
          return b.build();
        });
  }

  // Performs compare-and-set and replies whether the swap happened.
  @Override
  public void cas(CasRequest req, StreamObserver<CasResponse> obs) {
    respond(
        "cas",
        obs,
        () -> {
          byte[] key = req.getKey().toByteArray();
          byte[] expected = req.getExpectAbsent() ? null : req.getExpected().toByteArray();
          byte[] newValue = req.getDelete() ? null : req.getNewValue().toByteArray();
          LsmEngine.validateSizes(key, newValue == null ? new byte[0] : newValue);
          return backend.cas(writeId(req.getHeader()), key, expected, newValue);
        },
        ok -> CasResponse.newBuilder().setSucceeded(ok).build());
  }

  // Converts the protobuf header into the backend's write id.
  private static KvBackend.WriteId writeId(RequestHeader h) {
    int shard = h.hasShardId() ? h.getShardId() : -1;
    return new KvBackend.WriteId(h.getClientId(), h.getSequence(), shard < 0 ? -1 : shard);
  }

  // Runs one call: applies the deadline, maps the result or error, and reports timing.
  private <T, R> void respond(
      String op, StreamObserver<R> obs, Supplier<CompletableFuture<T>> call, Function<T, R> map) {
    long start = System.nanoTime();
    CompletableFuture<T> future;
    try {
      future = call.get();
    } catch (RuntimeException e) {
      observer.onRequest(op, System.nanoTime() - start, false);
      obs.onError(GrpcErrors.toStatus(e));
      return;
    }
    Deadline deadline = Context.current().getDeadline();
    if (deadline != null) {
      future =
          future.orTimeout(
              Math.max(1, deadline.timeRemaining(TimeUnit.MILLISECONDS)), TimeUnit.MILLISECONDS);
    }
    future.whenComplete(
        (value, error) -> {
          observer.onRequest(op, System.nanoTime() - start, error == null);
          if (error != null) {
            obs.onError(GrpcErrors.toStatus(error));
            return;
          }
          try {
            obs.onNext(map.apply(value));
            obs.onCompleted();
          } catch (RuntimeException e) {
            obs.onError(GrpcErrors.toStatus(e));
          }
        });
  }
}

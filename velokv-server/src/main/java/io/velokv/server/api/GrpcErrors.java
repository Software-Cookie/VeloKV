package io.velokv.server.api;

import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.velokv.storage.common.CorruptionException;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;

// Maps internal exceptions to gRPC status codes plus routing hints in trailing metadata.
//
//   IllegalArgumentException -> INVALID_ARGUMENT
//   NotLeader / WrongShard   -> FAILED_PRECONDITION, with velokv-error / -leader / -shard trailers
//   NoLeader, shutdown       -> UNAVAILABLE (safe to retry)
//   TimeoutException         -> DEADLINE_EXCEEDED
//   CorruptionException      -> DATA_LOSS
//   anything else            -> INTERNAL
public final class GrpcErrors {

  // Trailer naming the routing error kind.
  public static final Metadata.Key<String> ERROR =
      Metadata.Key.of("velokv-error", Metadata.ASCII_STRING_MARSHALLER);

  // Trailer with the leader's host:port.
  public static final Metadata.Key<String> LEADER =
      Metadata.Key.of("velokv-leader", Metadata.ASCII_STRING_MARSHALLER);

  // Trailer with the shard id that owns the key.
  public static final Metadata.Key<String> SHARD =
      Metadata.Key.of("velokv-shard", Metadata.ASCII_STRING_MARSHALLER);

  private GrpcErrors() {}

  // Converts any exception thrown by the engine or Raft into the matching gRPC status.
  public static StatusRuntimeException toStatus(Throwable error) {
    Throwable e = unwrap(error);
    Metadata trailers = new Metadata();
    Status status =
        switch (e) {
          case StatusRuntimeException sre -> sre.getStatus();
          case RoutingException.NotLeader nl -> {
            trailers.put(ERROR, "NOT_LEADER");
            trailers.put(SHARD, Integer.toString(nl.shardId()));
            if (nl.leaderAddress() != null) {
              trailers.put(LEADER, nl.leaderAddress());
            }
            yield Status.FAILED_PRECONDITION.withDescription(nl.getMessage());
          }
          case RoutingException.WrongShard ws -> {
            trailers.put(ERROR, "WRONG_SHARD");
            trailers.put(SHARD, Integer.toString(ws.shardId()));
            yield Status.FAILED_PRECONDITION.withDescription(ws.getMessage());
          }
          case RoutingException.NoLeader nol -> {
            trailers.put(ERROR, "NO_LEADER");
            trailers.put(SHARD, Integer.toString(nol.shardId()));
            yield Status.UNAVAILABLE.withDescription(nol.getMessage());
          }
          case IllegalArgumentException iae ->
              Status.INVALID_ARGUMENT.withDescription(iae.getMessage());
          case TimeoutException te -> Status.DEADLINE_EXCEEDED.withDescription("request timed out");
          case CorruptionException ce -> Status.DATA_LOSS.withDescription(ce.getMessage());
          case CancellationException ce -> Status.CANCELLED.withDescription("request cancelled");
          case IllegalStateException ise -> Status.UNAVAILABLE.withDescription(ise.getMessage());
          default -> Status.INTERNAL.withDescription(e.toString()).withCause(e);
        };
    return status.asRuntimeException(trailers);
  }

  // Strips CompletableFuture wrappers to reach the real cause.
  static Throwable unwrap(Throwable e) {
    Throwable t = e;
    while ((t instanceof CompletionException || t instanceof ExecutionException)
        && t.getCause() != null) {
      t = t.getCause();
    }
    return t;
  }
}

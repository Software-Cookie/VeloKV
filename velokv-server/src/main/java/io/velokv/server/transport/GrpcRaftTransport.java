package io.velokv.server.transport;

import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.stub.MetadataUtils;
import io.grpc.stub.StreamObserver;
import io.velokv.proto.RaftServiceGrpc;
import io.velokv.raft.message.RaftMessages;
import io.velokv.raft.transport.RaftTransport;
import io.velokv.server.api.GrpcErrors;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

// RaftTransport over gRPC for one Raft group. Each call gets a deadline so a dead peer turns into
// a failed future quickly; Raft simply retries on the next heartbeat.
public final class GrpcRaftTransport implements RaftTransport {

  // Deadline for one snapshot chunk (the receiver may restore the state machine before replying).
  static final long SNAPSHOT_TIMEOUT_MILLIS = 30_000;

  private final int groupId;
  private final PeerChannels channels;
  private final long voteTimeoutMillis;
  private final long appendTimeoutMillis;

  // Creates the transport for one group using shared peer channels.
  public GrpcRaftTransport(
      int groupId, PeerChannels channels, long voteTimeoutMillis, long appendTimeoutMillis) {
    this.groupId = groupId;
    this.channels = channels;
    this.voteTimeoutMillis = voteTimeoutMillis;
    this.appendTimeoutMillis = appendTimeoutMillis;
  }

  // Returns an async stub for a peer with the given deadline; every call names its target node so
  // a request that reaches the wrong node (stale IP) is refused instead of miscounted.
  private RaftServiceGrpc.RaftServiceStub stub(String peer, long timeoutMillis) {
    Metadata headers = new Metadata();
    headers.put(TargetNodeInterceptor.TARGET, peer);
    return RaftServiceGrpc.newStub(channels.channel(peer))
        .withInterceptors(MetadataUtils.newAttachHeadersInterceptor(headers))
        .withDeadlineAfter(timeoutMillis, TimeUnit.MILLISECONDS);
  }

  // Converts the vote request to protobuf, calls the peer, and converts the reply back.
  @Override
  public CompletableFuture<RaftMessages.RequestVoteResponse> requestVote(
      String peer, RaftMessages.RequestVoteRequest request) {
    CompletableFuture<io.velokv.proto.RequestVoteResponse> f = new CompletableFuture<>();
    stub(peer, voteTimeoutMillis).requestVote(RaftCodec.toProto(groupId, request), observer(f));
    return watch(peer, f).thenApply(RaftCodec::fromProto);
  }

  // Converts the AppendEntries request to protobuf, calls the peer, and converts the reply back.
  @Override
  public CompletableFuture<RaftMessages.AppendEntriesResponse> appendEntries(
      String peer, RaftMessages.AppendEntriesRequest request) {
    CompletableFuture<io.velokv.proto.AppendEntriesResponse> f = new CompletableFuture<>();
    stub(peer, appendTimeoutMillis).appendEntries(RaftCodec.toProto(groupId, request), observer(f));
    return watch(peer, f).thenApply(RaftCodec::fromProto);
  }

  // Sends one snapshot chunk; chunks can be large, so the deadline is generous.
  @Override
  public CompletableFuture<RaftMessages.InstallSnapshotResponse> installSnapshot(
      String peer, RaftMessages.InstallSnapshotRequest request) {
    CompletableFuture<io.velokv.proto.InstallSnapshotResponse> f = new CompletableFuture<>();
    stub(peer, SNAPSHOT_TIMEOUT_MILLIS)
        .installSnapshot(RaftCodec.toProto(groupId, request), observer(f));
    return watch(peer, f).thenApply(RaftCodec::fromProto);
  }

  // Tells the channel pool about failed calls: short reconnect backoff, and a fresh channel when
  // the call reached the wrong node.
  private <T> CompletableFuture<T> watch(String peer, CompletableFuture<T> f) {
    return f.whenComplete(
        (v, err) -> {
          if (err == null) {
            return;
          }
          Metadata trailers = Status.trailersFromThrowable(err);
          if (trailers != null
              && TargetNodeInterceptor.WRONG_NODE.equals(trailers.get(GrpcErrors.ERROR))) {
            channels.reset(peer);
          } else {
            channels.onFailure(peer);
          }
        });
  }

  // Returns a gRPC observer that completes the future with the single response or the error.
  static <T> StreamObserver<T> observer(CompletableFuture<T> f) {
    return new StreamObserver<>() {
      // Stores the response.
      @Override
      public void onNext(T value) {
        f.complete(value);
      }

      // Fails the future.
      @Override
      public void onError(Throwable t) {
        f.completeExceptionally(t);
      }

      // Fails the future if the call ended without a response (a no-op after onNext).
      @Override
      public void onCompleted() {
        f.completeExceptionally(new IllegalStateException("no response"));
      }
    };
  }
}

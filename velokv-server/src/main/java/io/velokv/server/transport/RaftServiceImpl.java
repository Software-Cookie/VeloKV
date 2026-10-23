package io.velokv.server.transport;

import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import io.velokv.proto.AppendEntriesRequest;
import io.velokv.proto.AppendEntriesResponse;
import io.velokv.proto.InstallSnapshotRequest;
import io.velokv.proto.InstallSnapshotResponse;
import io.velokv.proto.RaftServiceGrpc;
import io.velokv.proto.RequestVoteRequest;
import io.velokv.proto.RequestVoteResponse;
import io.velokv.raft.RaftNode;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;
import java.util.function.IntFunction;

// Receives Raft RPCs from peers and hands them to the right local Raft group by group id.
public final class RaftServiceImpl extends RaftServiceGrpc.RaftServiceImplBase {

  private final IntFunction<RaftNode> groups;

  // Creates the service; groups maps a group id to the local RaftNode (or null).
  public RaftServiceImpl(IntFunction<RaftNode> groups) {
    this.groups = groups;
  }

  // Finds the Raft group, hands it the vote request, and replies with its answer.
  @Override
  public void requestVote(RequestVoteRequest req, StreamObserver<RequestVoteResponse> obs) {
    RaftNode node = groups.apply(req.getGroupId());
    if (node == null) {
      obs.onError(unknownGroup(req.getGroupId()));
      return;
    }
    reply(node.handleRequestVote(RaftCodec.fromProto(req)), RaftCodec::toProto, obs);
  }

  // Finds the Raft group, hands it the AppendEntries request, and replies with its answer.
  @Override
  public void appendEntries(AppendEntriesRequest req, StreamObserver<AppendEntriesResponse> obs) {
    RaftNode node = groups.apply(req.getGroupId());
    if (node == null) {
      obs.onError(unknownGroup(req.getGroupId()));
      return;
    }
    reply(node.handleAppendEntries(RaftCodec.fromProto(req)), RaftCodec::toProto, obs);
  }

  // Finds the Raft group, hands it the snapshot chunk, and replies with its answer.
  @Override
  public void installSnapshot(
      InstallSnapshotRequest req, StreamObserver<InstallSnapshotResponse> obs) {
    RaftNode node = groups.apply(req.getGroupId());
    if (node == null) {
      obs.onError(unknownGroup(req.getGroupId()));
      return;
    }
    reply(node.handleInstallSnapshot(RaftCodec.fromProto(req)), RaftCodec::toProto, obs);
  }

  // Builds the error for a group this node does not host.
  static RuntimeException unknownGroup(int groupId) {
    return Status.NOT_FOUND.withDescription("no raft group " + groupId).asRuntimeException();
  }

  // Sends the future's result (converted) or its error to the gRPC observer.
  static <A, B> void reply(CompletableFuture<A> f, Function<A, B> convert, StreamObserver<B> obs) {
    f.whenComplete(
        (value, error) -> {
          if (error != null) {
            obs.onError(
                Status.UNAVAILABLE.withDescription(error.getMessage()).asRuntimeException());
          } else {
            obs.onNext(convert.apply(value));
            obs.onCompleted();
          }
        });
  }
}

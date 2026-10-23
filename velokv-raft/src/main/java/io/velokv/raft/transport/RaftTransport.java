package io.velokv.raft.transport;

import io.velokv.raft.message.RaftMessages.AppendEntriesRequest;
import io.velokv.raft.message.RaftMessages.AppendEntriesResponse;
import io.velokv.raft.message.RaftMessages.InstallSnapshotRequest;
import io.velokv.raft.message.RaftMessages.InstallSnapshotResponse;
import io.velokv.raft.message.RaftMessages.RequestVoteRequest;
import io.velokv.raft.message.RaftMessages.RequestVoteResponse;
import java.util.concurrent.CompletableFuture;

// How a RaftNode talks to its peers. Calls are asynchronous; a future must eventually complete,
// exceptionally if the peer is unreachable or the call times out. The production implementation
// uses gRPC; tests use an in-process simulated network.
public interface RaftTransport {

  // Sends a vote request to a peer and returns a future for the reply.
  CompletableFuture<RequestVoteResponse> requestVote(String peerId, RequestVoteRequest request);

  // Sends an AppendEntries request to a peer and returns a future for the reply.
  CompletableFuture<AppendEntriesResponse> appendEntries(
      String peerId, AppendEntriesRequest request);

  // Sends one snapshot chunk to a peer and returns a future for the reply.
  CompletableFuture<InstallSnapshotResponse> installSnapshot(
      String peerId, InstallSnapshotRequest request);
}

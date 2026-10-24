package io.velokv.server.transport;

import io.grpc.Metadata;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.Status;
import io.velokv.server.api.GrpcErrors;

// Rejects Raft RPCs that were meant for a different node.
//
// Peers dial each other by host name. If a node restarts with a new IP (a recreated container,
// a rescheduled VM), a cached channel or DNS answer can deliver a peer's traffic to whichever
// node now owns the old IP. Raft would then credit that node's acknowledgement to the wrong
// follower and could count fewer distinct replicas than a majority. Every Raft request therefore
// names its target in the velokv-target-node header, and a mismatch is refused with WRONG_NODE
// so the sender rebuilds its channel.
public final class TargetNodeInterceptor implements ServerInterceptor {

  // Header carrying the node id the sender meant to reach.
  public static final Metadata.Key<String> TARGET =
      Metadata.Key.of("velokv-target-node", Metadata.ASCII_STRING_MARSHALLER);

  // Trailer value marking a request that reached the wrong node.
  public static final String WRONG_NODE = "WRONG_NODE";

  private final String nodeId;

  // Creates the interceptor for this node's id.
  public TargetNodeInterceptor(String nodeId) {
    this.nodeId = nodeId;
  }

  // Lets the call through only if it names this node (or names nobody).
  @Override
  public <Q, R> ServerCall.Listener<Q> interceptCall(
      ServerCall<Q, R> call, Metadata headers, ServerCallHandler<Q, R> next) {
    String target = headers.get(TARGET);
    if (target != null && !target.equals(nodeId)) {
      Metadata trailers = new Metadata();
      trailers.put(GrpcErrors.ERROR, WRONG_NODE);
      call.close(
          Status.UNAVAILABLE.withDescription("raft request for " + target + " reached " + nodeId),
          trailers);
      return new ServerCall.Listener<>() {};
    }
    return next.startCall(call, headers);
  }
}

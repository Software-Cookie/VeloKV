package io.velokv.server.api;

import io.grpc.stub.StreamObserver;
import io.velokv.proto.AdminServiceGrpc;
import io.velokv.proto.ClusterConfigRequest;
import io.velokv.proto.ClusterConfigResponse;
import io.velokv.proto.ClusterStatusRequest;
import io.velokv.proto.ClusterStatusResponse;

// gRPC implementation of the admin API used by the CLI, dashboard and smart clients.
public final class AdminServiceImpl extends AdminServiceGrpc.AdminServiceImplBase {

  private final KvBackend backend;

  // Creates the service on top of a backend.
  public AdminServiceImpl(KvBackend backend) {
    this.backend = backend;
  }

  // Replies with the live Raft and storage status of every shard on this node.
  @Override
  public void clusterStatus(ClusterStatusRequest req, StreamObserver<ClusterStatusResponse> obs) {
    try {
      obs.onNext(backend.status());
      obs.onCompleted();
    } catch (RuntimeException e) {
      obs.onError(GrpcErrors.toStatus(e));
    }
  }

  // Replies with shard count, virtual nodes, node addresses and leader hints.
  @Override
  public void clusterConfig(ClusterConfigRequest req, StreamObserver<ClusterConfigResponse> obs) {
    try {
      obs.onNext(backend.config());
      obs.onCompleted();
    } catch (RuntimeException e) {
      obs.onError(GrpcErrors.toStatus(e));
    }
  }
}

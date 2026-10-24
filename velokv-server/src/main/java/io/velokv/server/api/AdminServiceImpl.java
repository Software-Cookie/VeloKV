package io.velokv.server.api;

import io.grpc.stub.StreamObserver;
import io.velokv.proto.AdminServiceGrpc;
import io.velokv.proto.ClusterConfigRequest;
import io.velokv.proto.ClusterConfigResponse;
import io.velokv.proto.ClusterStatusRequest;
import io.velokv.proto.ClusterStatusResponse;
import io.velokv.proto.NodeMetrics;
import java.util.function.Supplier;

// gRPC implementation of the admin API used by the CLI, dashboard and smart clients.
public final class AdminServiceImpl extends AdminServiceGrpc.AdminServiceImplBase {

  private final KvBackend backend;
  private final Supplier<NodeMetrics> metrics;

  // Creates the service on top of a backend; metrics supplies request counters and latencies.
  public AdminServiceImpl(KvBackend backend, Supplier<NodeMetrics> metrics) {
    this.backend = backend;
    this.metrics = metrics;
  }

  // Replies with the live Raft and storage status of every shard on this node.
  @Override
  public void clusterStatus(ClusterStatusRequest req, StreamObserver<ClusterStatusResponse> obs) {
    try {
      obs.onNext(backend.status().toBuilder().setMetrics(metrics.get()).build());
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

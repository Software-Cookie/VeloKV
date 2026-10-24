package io.velokv.server.api;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.protobuf.ByteString;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.ServerInterceptors;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.velokv.proto.AdminServiceGrpc;
import io.velokv.proto.CasRequest;
import io.velokv.proto.ClusterConfigRequest;
import io.velokv.proto.ClusterStatusRequest;
import io.velokv.proto.DeleteRequest;
import io.velokv.proto.GetRequest;
import io.velokv.proto.KvServiceGrpc;
import io.velokv.proto.NodeMetrics;
import io.velokv.proto.PutRequest;
import io.velokv.proto.RequestHeader;
import io.velokv.proto.ScanRequest;
import io.velokv.server.standalone.StandaloneBackend;
import io.velokv.storage.engine.EngineOptions;
import io.velokv.storage.engine.LsmEngine;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class KvServiceImplTest {

  @TempDir Path dir;
  private Server server;
  private ManagedChannel channel;
  private KvServiceGrpc.KvServiceBlockingStub stub;
  private final List<String> observed = new ArrayList<>();

  @BeforeEach
  void start() throws Exception {
    String name = InProcessServerBuilder.generateName();
    StandaloneBackend backend =
        new StandaloneBackend(LsmEngine.open(EngineOptions.defaults(dir)), "n1", "localhost:1");
    KvServiceImpl.RequestObserver obs =
        (op, nanos, ok) -> {
          synchronized (observed) {
            observed.add(op + ":" + ok);
          }
        };
    DeadlineInterceptor deadlines =
        new DeadlineInterceptor(5000, Executors.newSingleThreadScheduledExecutor());
    server =
        InProcessServerBuilder.forName(name)
            .directExecutor()
            .addService(ServerInterceptors.intercept(new KvServiceImpl(backend, obs), deadlines))
            .addService(new AdminServiceImpl(backend, NodeMetrics::getDefaultInstance))
            .build()
            .start();
    channel = InProcessChannelBuilder.forName(name).directExecutor().build();
    stub = KvServiceGrpc.newBlockingStub(channel).withDeadlineAfter(5, TimeUnit.SECONDS);
  }

  @AfterEach
  void stop() {
    channel.shutdownNow();
    server.shutdownNow();
  }

  // Builds a write header.
  private static RequestHeader header(long seq) {
    return RequestHeader.newBuilder().setClientId("c1").setSequence(seq).setShardId(-1).build();
  }

  // Encodes a string as a ByteString.
  private static ByteString b(String s) {
    return ByteString.copyFromUtf8(s);
  }

  @Test
  void putGetDeleteScanAndCas() {
    stub.put(PutRequest.newBuilder().setHeader(header(1)).setKey(b("a")).setValue(b("1")).build());
    stub.put(PutRequest.newBuilder().setHeader(header(2)).setKey(b("b")).setValue(b("2")).build());
    assertThat(stub.get(GetRequest.newBuilder().setKey(b("a")).build()).getValue())
        .isEqualTo(b("1"));
    stub.delete(DeleteRequest.newBuilder().setHeader(header(3)).setKey(b("a")).build());
    assertThat(stub.get(GetRequest.newBuilder().setKey(b("a")).build()).getFound()).isFalse();
    var scan = stub.scan(ScanRequest.newBuilder().setStartKey(b("a")).setLimit(10).build());
    assertThat(scan.getEntriesList())
        .extracting(kv -> kv.getKey().toStringUtf8())
        .containsExactly("b");
    var cas =
        stub.cas(
            CasRequest.newBuilder()
                .setHeader(header(4))
                .setKey(b("b"))
                .setExpected(b("2"))
                .setNewValue(b("3"))
                .build());
    assertThat(cas.getSucceeded()).isTrue();
    var casAbsent =
        stub.cas(
            CasRequest.newBuilder()
                .setHeader(header(5))
                .setKey(b("b"))
                .setExpectAbsent(true)
                .setDelete(true)
                .build());
    assertThat(casAbsent.getSucceeded()).isFalse();
    assertThat(observed).contains("put:true", "get:true", "scan:true", "cas:true");
  }

  @Test
  void invalidSizesAreRejectedWithInvalidArgument() {
    assertThatThrownBy(
            () ->
                stub.put(
                    PutRequest.newBuilder().setHeader(header(1)).setKey(ByteString.EMPTY).build()))
        .isInstanceOf(StatusRuntimeException.class)
        .extracting(e -> ((StatusRuntimeException) e).getStatus().getCode())
        .isEqualTo(Status.Code.INVALID_ARGUMENT);
    assertThatThrownBy(() -> stub.scan(ScanRequest.newBuilder().setLimit(1_000_000).build()))
        .extracting(e -> ((StatusRuntimeException) e).getStatus().getCode())
        .isEqualTo(Status.Code.INVALID_ARGUMENT);
    assertThat(observed).contains("put:false");
  }

  @Test
  void adminEndpointsDescribeTheNode() {
    var admin = AdminServiceGrpc.newBlockingStub(channel);
    var status = admin.clusterStatus(ClusterStatusRequest.getDefaultInstance());
    assertThat(status.getNodeId()).isEqualTo("n1");
    assertThat(status.getShards(0).getRole()).isEqualTo("STANDALONE");
    var config = admin.clusterConfig(ClusterConfigRequest.getDefaultInstance());
    assertThat(config.getShardCount()).isEqualTo(1);
    assertThat(config.getLeadersMap()).containsEntry(0, "n1");
  }

  @Test
  void expiredDeadlineIsRejectedBeforeWork() {
    var expired =
        KvServiceGrpc.newBlockingStub(channel).withDeadlineAfter(-1, TimeUnit.MILLISECONDS);
    assertThatThrownBy(() -> expired.get(GetRequest.newBuilder().setKey(b("a")).build()))
        .extracting(e -> ((StatusRuntimeException) e).getStatus().getCode())
        .isEqualTo(Status.Code.DEADLINE_EXCEEDED);
    var noDeadline = KvServiceGrpc.newBlockingStub(channel);
    assertThat(noDeadline.get(GetRequest.newBuilder().setKey(b("zz")).build()).getFound())
        .isFalse();
  }
}

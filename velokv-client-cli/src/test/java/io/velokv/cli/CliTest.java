package io.velokv.cli;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.ByteString;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.StreamObserver;
import io.velokv.proto.AdminServiceGrpc;
import io.velokv.proto.CasRequest;
import io.velokv.proto.CasResponse;
import io.velokv.proto.ClusterConfigRequest;
import io.velokv.proto.ClusterConfigResponse;
import io.velokv.proto.ClusterStatusRequest;
import io.velokv.proto.ClusterStatusResponse;
import io.velokv.proto.DeleteRequest;
import io.velokv.proto.DeleteResponse;
import io.velokv.proto.GetRequest;
import io.velokv.proto.GetResponse;
import io.velokv.proto.KvServiceGrpc;
import io.velokv.proto.PutRequest;
import io.velokv.proto.PutResponse;
import io.velokv.proto.ScanRequest;
import io.velokv.proto.ScanResponse;
import io.velokv.proto.ShardStatus;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.util.Map;
import java.util.concurrent.ConcurrentSkipListMap;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

// Runs every CLI command against a small in-memory fake server on a real TCP port.
class CliTest {

  private Server server;
  private final Map<String, String> data = new ConcurrentSkipListMap<>();

  @BeforeEach
  void start() throws Exception {
    server =
        NettyServerBuilder.forPort(0)
            .addService(new FakeKv())
            .addService(new FakeAdmin())
            .build()
            .start();
  }

  @AfterEach
  void stop() {
    server.shutdownNow();
  }

  // Runs the CLI and returns exit code plus captured output.
  private String[] run(String... args) {
    StringWriter out = new StringWriter();
    StringWriter err = new StringWriter();
    String[] full = new String[args.length + 2];
    full[0] = "--server";
    full[1] = "localhost:" + server.getPort();
    System.arraycopy(args, 0, full, 2, args.length);
    int code = VeloKvCli.execute(full, new PrintWriter(out, true), new PrintWriter(err, true));
    return new String[] {Integer.toString(code), out.toString().trim(), err.toString().trim()};
  }

  @Test
  void putGetDelScanCasAndStatus() {
    assertThat(run("put", "user:1", "Ada")).containsExactly("0", "OK", "");
    assertThat(run("get", "user:1")[1]).isEqualTo("Ada");
    assertThat(run("put", "user:2", "Grace")[0]).isEqualTo("0");
    assertThat(run("scan", "user:", "user:9", "--limit", "10")[1])
        .contains("user:1 = Ada", "user:2 = Grace", "(2 entries)");
    assertThat(run("cas", "user:1", "Ada", "Ada King")[1]).isEqualTo("OK");
    assertThat(run("cas", "user:1", "Ada", "x")[0]).isEqualTo("2");
    assertThat(run("cas", "fresh", "--absent", "new")[1]).isEqualTo("OK");
    assertThat(run("get", "fresh")[1]).isEqualTo("new");
    assertThat(run("del", "user:1")[1]).isEqualTo("OK");
    assertThat(run("get", "user:1")[1]).isEqualTo("(nil)");
    assertThat(run("cluster", "status")[1]).contains("shard", "LEADER", "n1");
  }

  @Test
  void errorsAreReadableAndUsageIsShown() {
    String[] r = run("get", "boom");
    assertThat(r[0]).isEqualTo("1");
    assertThat(r[2]).contains("INTERNAL", "fake failure");
    assertThat(run("cas", "k", "v")[2]).contains("expected 2 value(s)");
    assertThat(run()[1]).contains("Usage:", "Command-line client for the VeloKV");
  }

  // In-memory KV service with one injected failure for the key "boom".
  private final class FakeKv extends KvServiceGrpc.KvServiceImplBase {
    @Override
    public void put(PutRequest r, StreamObserver<PutResponse> o) {
      data.put(r.getKey().toStringUtf8(), r.getValue().toStringUtf8());
      o.onNext(PutResponse.getDefaultInstance());
      o.onCompleted();
    }

    @Override
    public void get(GetRequest r, StreamObserver<GetResponse> o) {
      String k = r.getKey().toStringUtf8();
      if (k.equals("boom")) {
        o.onError(Status.INTERNAL.withDescription("fake failure").asRuntimeException());
        return;
      }
      String v = data.get(k);
      o.onNext(
          v == null
              ? GetResponse.newBuilder().setFound(false).build()
              : GetResponse.newBuilder()
                  .setFound(true)
                  .setValue(ByteString.copyFromUtf8(v))
                  .build());
      o.onCompleted();
    }

    @Override
    public void delete(DeleteRequest r, StreamObserver<DeleteResponse> o) {
      data.remove(r.getKey().toStringUtf8());
      o.onNext(DeleteResponse.getDefaultInstance());
      o.onCompleted();
    }

    @Override
    public void scan(ScanRequest r, StreamObserver<ScanResponse> o) {
      ScanResponse.Builder b = ScanResponse.newBuilder();
      String start = r.getStartKey().toStringUtf8();
      String end = r.getEndKey().toStringUtf8();
      data.forEach(
          (k, v) -> {
            if (k.compareTo(start) >= 0 && (end.isEmpty() || k.compareTo(end) < 0)) {
              b.addEntriesBuilder()
                  .setKey(ByteString.copyFromUtf8(k))
                  .setValue(ByteString.copyFromUtf8(v));
            }
          });
      o.onNext(b.build());
      o.onCompleted();
    }

    @Override
    public void cas(CasRequest r, StreamObserver<CasResponse> o) {
      String k = r.getKey().toStringUtf8();
      boolean ok =
          r.getExpectAbsent()
              ? !data.containsKey(k)
              : r.getExpected().toStringUtf8().equals(data.get(k));
      if (ok) {
        data.put(k, r.getNewValue().toStringUtf8());
      }
      o.onNext(CasResponse.newBuilder().setSucceeded(ok).build());
      o.onCompleted();
    }
  }

  // Admin service reporting one leader shard.
  private static final class FakeAdmin extends AdminServiceGrpc.AdminServiceImplBase {
    // Reports a single-shard layout so the smart client routes everything to this server.
    @Override
    public void clusterConfig(ClusterConfigRequest r, StreamObserver<ClusterConfigResponse> o) {
      o.onNext(ClusterConfigResponse.newBuilder().setShardCount(1).setVirtualNodes(1).build());
      o.onCompleted();
    }

    @Override
    public void clusterStatus(ClusterStatusRequest r, StreamObserver<ClusterStatusResponse> o) {
      o.onNext(
          ClusterStatusResponse.newBuilder()
              .setNodeId("n1")
              .setAddress("localhost")
              .addShards(ShardStatus.newBuilder().setShardId(0).setRole("LEADER").setLeaderId("n1"))
              .build());
      o.onCompleted();
    }
  }
}

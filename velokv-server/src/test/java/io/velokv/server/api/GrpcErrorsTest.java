package io.velokv.server.api;

import static org.assertj.core.api.Assertions.assertThat;

import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.velokv.storage.common.CorruptionException;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeoutException;
import org.junit.jupiter.api.Test;

class GrpcErrorsTest {

  // Returns the status code produced for an exception.
  private static Status.Code code(Throwable t) {
    return GrpcErrors.toStatus(t).getStatus().getCode();
  }

  @Test
  void mapsEveryKnownErrorKind() {
    assertThat(code(new IllegalArgumentException("x"))).isEqualTo(Status.Code.INVALID_ARGUMENT);
    assertThat(code(new TimeoutException())).isEqualTo(Status.Code.DEADLINE_EXCEEDED);
    assertThat(code(new CorruptionException("bad"))).isEqualTo(Status.Code.DATA_LOSS);
    assertThat(code(new CancellationException())).isEqualTo(Status.Code.CANCELLED);
    assertThat(code(new IllegalStateException("closed"))).isEqualTo(Status.Code.UNAVAILABLE);
    assertThat(code(new RuntimeException("boom"))).isEqualTo(Status.Code.INTERNAL);
    assertThat(code(Status.ABORTED.asRuntimeException())).isEqualTo(Status.Code.ABORTED);
    assertThat(code(new CompletionException(new TimeoutException())))
        .isEqualTo(Status.Code.DEADLINE_EXCEEDED);
  }

  @Test
  void routingErrorsCarryHints() {
    StatusRuntimeException nl = GrpcErrors.toStatus(new RoutingException.NotLeader(2, "h:1"));
    assertThat(nl.getStatus().getCode()).isEqualTo(Status.Code.FAILED_PRECONDITION);
    assertThat(nl.getTrailers().get(GrpcErrors.ERROR)).isEqualTo("NOT_LEADER");
    assertThat(nl.getTrailers().get(GrpcErrors.LEADER)).isEqualTo("h:1");
    assertThat(nl.getTrailers().get(GrpcErrors.SHARD)).isEqualTo("2");
    StatusRuntimeException unknownLeader =
        GrpcErrors.toStatus(new RoutingException.NotLeader(2, null));
    assertThat(unknownLeader.getTrailers().get(GrpcErrors.LEADER)).isNull();
    StatusRuntimeException ws = GrpcErrors.toStatus(new RoutingException.WrongShard(3));
    assertThat(ws.getTrailers().get(GrpcErrors.ERROR)).isEqualTo("WRONG_SHARD");
    StatusRuntimeException none = GrpcErrors.toStatus(new RoutingException.NoLeader(1));
    assertThat(none.getStatus().getCode()).isEqualTo(Status.Code.UNAVAILABLE);
    assertThat(none.getTrailers().get(GrpcErrors.ERROR)).isEqualTo("NO_LEADER");
  }
}

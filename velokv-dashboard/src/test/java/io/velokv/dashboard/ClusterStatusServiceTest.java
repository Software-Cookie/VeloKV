package io.velokv.dashboard;

import static org.assertj.core.api.Assertions.assertThat;

import io.velokv.proto.ClusterStatusResponse;
import io.velokv.proto.ShardStatus;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

class ClusterStatusServiceTest {

  @Test
  void ratesAreComputedFromCounterDeltas() {
    assertThat(ClusterStatusService.opsPerSecond(null, 100, 1000)).isZero();
    assertThat(ClusterStatusService.opsPerSecond(new long[] {100, 1000}, 600, 2000))
        .isEqualTo(500.0);
    assertThat(ClusterStatusService.opsPerSecond(new long[] {100, 1000}, 50, 2000)).isZero();
  }

  @Test
  void shardsAreMergedAcrossNodesPreferringTheLeadersView() {
    Map<String, ClusterStatusResponse> answers = new TreeMap<>();
    answers.put(
        "n1",
        ClusterStatusResponse.newBuilder()
            .setNodeId("n1")
            .addShards(
                ShardStatus.newBuilder()
                    .setShardId(0)
                    .setRole("FOLLOWER")
                    .setTerm(3)
                    .setLeaderId("n2"))
            .build());
    answers.put(
        "n2",
        ClusterStatusResponse.newBuilder()
            .setNodeId("n2")
            .addShards(
                ShardStatus.newBuilder()
                    .setShardId(0)
                    .setRole("LEADER")
                    .setTerm(3)
                    .setLeaderId("n2")
                    .setCommitIndex(42))
            .build());
    List<ClusterView.ShardView> shards = ClusterStatusService.shards(answers);
    assertThat(shards).hasSize(1);
    assertThat(shards.get(0).leader()).isEqualTo("n2");
    assertThat(shards.get(0).commitIndex()).isEqualTo(42);
    assertThat(shards.get(0).replicas()).hasSize(2);
  }

  @Test
  void unreachableNodesAreShownAsDownAndListenersAreNotified() {
    ClusterStatusService service = new ClusterStatusService("localhost:1");
    try {
      AtomicReference<ClusterView> seen = new AtomicReference<>();
      service.subscribe(seen::set);
      service.poll();
      assertThat(service.current().nodes()).hasSize(1);
      assertThat(service.current().nodes().get(0).up()).isFalse();
      assertThat(seen.get()).isSameAs(service.current());
      service.unsubscribe(seen::set);
    } finally {
      service.close();
    }
  }
}

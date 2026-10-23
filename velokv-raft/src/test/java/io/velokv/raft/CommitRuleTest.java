package io.velokv.raft;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.velokv.raft.log.LogEntry;
import io.velokv.raft.message.RaftMessages.AppendEntriesRequest;
import io.velokv.raft.message.RaftMessages.AppendEntriesResponse;
import io.velokv.raft.sim.SimCluster;
import java.util.List;
import org.junit.jupiter.api.Test;

// Unit tests of the commit rule and follower-side consistency checks, driving one node's internal
// state directly (same package).
class CommitRuleTest {

  // Builds a quiet cluster and returns node n1 with all peers crashed, so nothing interferes.
  private static RaftNode isolatedNode(SimCluster c) {
    c.crash("n2");
    c.crash("n3");
    return c.node("n1").orElseThrow();
  }

  @Test
  void figure8OldTermEntryOnMajorityIsNotCommittedByCounting() {
    SimCluster c = SimCluster.create(3, 31);
    RaftNode n = isolatedNode(c);
    c.runFor(1);
    // Log: index 1 from term 1, index 2 from term 2 (like S1 in Figure 8 (c)); now term 4.
    n.log.resetTo(0, 0);
    n.log.append(List.of(LogEntry.noop(1, 1), LogEntry.noop(2, 2)));
    n.currentTerm = 4;
    n.role = Role.LEADER;
    n.commitIndex = 1;
    n.progress.put("n2", new FollowerProgress(3, 0));
    n.progress.put("n3", new FollowerProgress(3, 0));
    n.progress.get("n2").matchIndex = 2;
    // Index 2 is on a majority (n1, n2) but carries term 2, not the current term 4.
    n.replication.advanceCommitIndex();
    assertThat(n.commitIndex).isEqualTo(1);
    // Once an entry of the current term is on a majority, everything before it commits too.
    n.log.append(List.of(LogEntry.noop(3, 4)));
    n.progress.get("n2").matchIndex = 3;
    n.replication.advanceCommitIndex();
    assertThat(n.commitIndex).isEqualTo(3);
  }

  @Test
  void followerReportsConflictHintsAndTruncatesUncommittedSuffix() {
    SimCluster c = SimCluster.create(3, 32);
    RaftNode n = isolatedNode(c);
    c.runFor(1);
    n.log.resetTo(0, 0);
    n.log.append(
        List.of(
            LogEntry.noop(1, 1), LogEntry.noop(2, 2), LogEntry.noop(3, 2), LogEntry.noop(4, 2)));
    n.currentTerm = 5;
    n.role = Role.FOLLOWER;
    n.commitIndex = 1;
    // Log too short: conflictTerm 0 and conflictIndex = lastIndex + 1.
    AppendEntriesResponse shortLog =
        n.replication.handleAppendEntries(new AppendEntriesRequest(5, "n2", 9, 5, List.of(), 1));
    assertThat(shortLog.success()).isFalse();
    assertThat(shortLog.conflictTerm()).isZero();
    assertThat(shortLog.conflictIndex()).isEqualTo(5);
    // Term mismatch at index 4: report term 2 and its first index, 2.
    AppendEntriesResponse mismatch =
        n.replication.handleAppendEntries(new AppendEntriesRequest(5, "n2", 4, 3, List.of(), 1));
    assertThat(mismatch.conflictTerm()).isEqualTo(2);
    assertThat(mismatch.conflictIndex()).isEqualTo(2);
    // Matching prefix at 2, conflicting entry at 3: truncate 3..4 and append the leader's entries.
    AppendEntriesResponse ok =
        n.replication.handleAppendEntries(
            new AppendEntriesRequest(5, "n2", 2, 2, List.of(LogEntry.noop(3, 5)), 3));
    assertThat(ok.success()).isTrue();
    assertThat(ok.matchIndex()).isEqualTo(3);
    assertThat(n.log.lastIndex()).isEqualTo(3);
    assertThat(n.log.termAt(3)).isEqualTo(5);
    assertThat(n.commitIndex).isEqualTo(3);
    // A stale leader is refused.
    assertThat(
            n.replication
                .handleAppendEntries(new AppendEntriesRequest(4, "old", 0, 0, List.of(), 0))
                .success())
        .isFalse();
    // Overwriting a committed entry is a safety violation and fails loudly.
    assertThatThrownBy(
            () ->
                n.replication.handleAppendEntries(
                    new AppendEntriesRequest(6, "n3", 1, 1, List.of(LogEntry.noop(2, 6)), 1)))
        .isInstanceOf(IllegalStateException.class);
  }
}

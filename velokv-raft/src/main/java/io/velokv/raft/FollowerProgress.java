package io.velokv.raft;

// The leader's view of one follower (Figure 2 "volatile state on leaders", plus bookkeeping).
//   nextIndex  - index of the next entry to send
//   matchIndex - highest index known to be replicated on the follower
//   inFlight   - an AppendEntries / snapshot chunk is outstanding (one at a time per follower)
//   lastContactMillis - when the follower last answered in the current term (check-quorum, leases)
//   lastAckSentMillis - send time of the newest request the follower acknowledged (leases)
//   ackedReadRound    - newest ReadIndex round this follower confirmed
final class FollowerProgress {

  long nextIndex;
  long matchIndex;
  boolean inFlight;
  long lastContactMillis;
  long lastAckSentMillis;
  long ackedReadRound;

  // Creates progress for a new leader: optimistic nextIndex, unknown match. No lease is assumed
  // until the follower acknowledges a request from this leader.
  FollowerProgress(long nextIndex, long now) {
    this.nextIndex = nextIndex;
    this.matchIndex = 0;
    this.lastContactMillis = now;
    this.lastAckSentMillis = Long.MIN_VALUE / 2;
  }

  // Records a successful append by moving matchIndex and nextIndex forward.
  void onSuccess(long newMatch) {
    if (newMatch > matchIndex) {
      matchIndex = newMatch;
    }
    nextIndex = Math.max(nextIndex, matchIndex + 1);
  }

  // Moves nextIndex back using the follower's conflict hint, never below matchIndex + 1.
  void onConflict(long newNextIndex) {
    nextIndex = Math.max(matchIndex + 1, Math.max(1, newNextIndex));
  }
}

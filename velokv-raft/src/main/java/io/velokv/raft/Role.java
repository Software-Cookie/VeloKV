package io.velokv.raft;

// The three Raft roles. Every node starts as a follower.
public enum Role {
  FOLLOWER,
  CANDIDATE,
  LEADER
}

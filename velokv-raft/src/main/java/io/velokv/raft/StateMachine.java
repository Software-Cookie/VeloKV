package io.velokv.raft;

// The application replicated by Raft. Raft hands it committed commands in log order, exactly once
// per member, on a dedicated apply thread.
//
// apply must be deterministic: every member applies the same commands in the same order and must
// reach the same state and return the same result. Business outcomes (for example a failed
// compare-and-set) are encoded in the result, never thrown.
public interface StateMachine {

  // Applies one committed command at the given log index and returns its result bytes.
  byte[] apply(long index, byte[] command);
}

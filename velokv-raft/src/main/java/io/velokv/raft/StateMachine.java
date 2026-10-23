package io.velokv.raft;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;

// The application replicated by Raft. Raft hands it committed commands in log order, exactly once
// per member, on a dedicated apply thread.
//
// apply must be deterministic: every member applies the same commands in the same order and must
// reach the same state and return the same result. Business outcomes (for example a failed
// compare-and-set) are encoded in the result, never thrown.
//
// Snapshots are also taken and restored on the apply thread, so they always see a state that
// includes exactly the entries applied so far.
public interface StateMachine {

  // Applies one committed command at the given log index and returns its result bytes.
  byte[] apply(long index, byte[] command);

  // Writes the complete current state to the stream.
  void writeSnapshot(OutputStream out) throws IOException;

  // Replaces the complete state with the snapshot read from the stream.
  void restoreSnapshot(InputStream in) throws IOException;
}

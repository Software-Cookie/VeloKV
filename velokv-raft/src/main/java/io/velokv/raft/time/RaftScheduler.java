package io.velokv.raft.time;

import java.util.Random;

// The single thread a RaftNode runs on, plus its timers and randomness.
//
// Every task submitted here runs on one thread, one at a time, so the Raft algorithm needs no
// locks (see ADR-003). Production uses EventLoop (a dedicated platform thread); the simulator uses
// a virtual clock so whole clusters run deterministically from a seed.
public interface RaftScheduler {

  // A scheduled task that can be cancelled.
  interface Cancellable {
    // Prevents the task from running if it has not run yet.
    void cancel();
  }

  // Runs the task on the node's event thread.
  void execute(Runnable task);

  // Runs the task on the event thread after the delay.
  Cancellable schedule(Runnable task, long delayMillis);

  // Returns a monotonic time in milliseconds.
  long nowMillis();

  // Returns the random source used for election timeouts (only call from the event thread).
  Random random();
}

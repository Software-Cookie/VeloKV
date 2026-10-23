package io.velokv.raft.sim;

import io.velokv.raft.time.RaftScheduler;
import java.util.PriorityQueue;
import java.util.Random;
import java.util.function.BooleanSupplier;

// Virtual time for deterministic simulation. Every node's event loop, timer and network delay is
// a task in one priority queue ordered by (time, insertion order). One thread runs the tasks, so
// a run is a pure function of the seed: a failing seed replays exactly.
public final class SimClock {

  // A queued task.
  private static final class Task implements Comparable<Task> {
    final long time;
    final long seq;
    final Runnable action;
    boolean cancelled;

    Task(long time, long seq, Runnable action) {
      this.time = time;
      this.seq = seq;
      this.action = action;
    }

    // Orders tasks by due time, then by insertion order.
    @Override
    public int compareTo(Task o) {
      return time != o.time ? Long.compare(time, o.time) : Long.compare(seq, o.seq);
    }
  }

  private final PriorityQueue<Task> queue = new PriorityQueue<>();
  private final Random random;
  private long now;
  private long seq;
  private long steps;

  // Creates a clock whose randomness derives from the seed.
  public SimClock(long seed) {
    this.random = new Random(seed);
  }

  // Returns the shared random source of the simulation.
  public Random random() {
    return random;
  }

  // Returns the current virtual time in milliseconds.
  public long now() {
    return now;
  }

  // Returns how many tasks have run so far.
  public long steps() {
    return steps;
  }

  // Schedules a task at now + delay and returns a handle that can cancel it.
  public RaftScheduler.Cancellable schedule(Runnable action, long delayMillis) {
    Task t = new Task(now + Math.max(0, delayMillis), seq++, action);
    queue.add(t);
    return () -> t.cancelled = true;
  }

  // Runs the next task; returns false if the queue is empty.
  public boolean step() {
    Task t = queue.poll();
    if (t == null) {
      return false;
    }
    now = Math.max(now, t.time);
    if (!t.cancelled) {
      steps++;
      t.action.run();
    }
    return true;
  }

  // Runs all tasks due within the next millis of virtual time, then advances the clock.
  public void runFor(long millis) {
    long end = now + millis;
    while (!queue.isEmpty() && queue.peek().time <= end) {
      step();
    }
    now = Math.max(now, end);
  }

  // Runs tasks until the condition holds or maxMillis of virtual time pass; returns the result.
  public boolean runUntil(BooleanSupplier condition, long maxMillis) {
    long end = now + maxMillis;
    while (!condition.getAsBoolean()) {
      if (queue.isEmpty() || queue.peek().time > end) {
        now = Math.max(now, end);
        return condition.getAsBoolean();
      }
      step();
    }
    return true;
  }

  // Returns a scheduler view for one node: all its tasks go through this clock.
  public RaftScheduler schedulerFor(long nodeSeed) {
    Random nodeRandom = new Random(nodeSeed);
    return new RaftScheduler() {
      // Queues the task to run now.
      @Override
      public void execute(Runnable task) {
        schedule(task, 0);
      }

      // Queues the task after the delay.
      @Override
      public Cancellable schedule(Runnable task, long delayMillis) {
        return SimClock.this.schedule(task, delayMillis);
      }

      // Returns virtual time.
      @Override
      public long nowMillis() {
        return now;
      }

      // Returns the node's own seeded random source.
      @Override
      public Random random() {
        return nodeRandom;
      }
    };
  }
}

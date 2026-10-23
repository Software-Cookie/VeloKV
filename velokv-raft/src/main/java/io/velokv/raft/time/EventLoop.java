package io.velokv.raft.time;

import java.util.Random;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

// Production RaftScheduler: one dedicated platform thread runs every task and timer of a Raft
// group, in submission order. A ScheduledThreadPoolExecutor with exactly one thread gives both a
// FIFO task queue and timers on the same thread.
public final class EventLoop implements RaftScheduler, AutoCloseable {

  private static final Logger LOG = LoggerFactory.getLogger(EventLoop.class);

  private final ScheduledThreadPoolExecutor executor;
  private final Random random = new Random();

  // Creates the loop with a named thread, e.g. "raft-2-n1" for group 2 on node n1.
  public EventLoop(String threadName) {
    this.executor =
        new ScheduledThreadPoolExecutor(
            1, r -> Thread.ofPlatform().daemon().name(threadName).unstarted(r));
    this.executor.setRemoveOnCancelPolicy(true);
  }

  // Queues the task; a failing task is logged so it can never kill the loop thread.
  @Override
  public void execute(Runnable task) {
    if (!executor.isShutdown()) {
      executor.execute(() -> runSafely(task));
    }
  }

  // Schedules the task after the delay.
  @Override
  public Cancellable schedule(Runnable task, long delayMillis) {
    if (executor.isShutdown()) {
      return () -> {};
    }
    ScheduledFuture<?> f =
        executor.schedule(() -> runSafely(task), delayMillis, TimeUnit.MILLISECONDS);
    return () -> f.cancel(false);
  }

  // Returns monotonic milliseconds from System.nanoTime.
  @Override
  public long nowMillis() {
    return System.nanoTime() / 1_000_000;
  }

  // Returns the loop's random source.
  @Override
  public Random random() {
    return random;
  }

  // Runs a task and logs any exception instead of propagating it.
  private static void runSafely(Runnable task) {
    try {
      task.run();
    } catch (RuntimeException e) {
      LOG.error("raft task failed", e);
    }
  }

  // Stops the thread after pending tasks finish (up to five seconds).
  @Override
  public void close() {
    executor.shutdown();
    try {
      if (!executor.awaitTermination(5, TimeUnit.SECONDS)) {
        executor.shutdownNow();
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      executor.shutdownNow();
    }
  }
}

package io.velokv.server.api;

import io.grpc.Context;
import io.grpc.Contexts;
import io.grpc.Deadline;
import io.grpc.Metadata;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.Status;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

// Enforces deadlines on every call: a call whose deadline already passed is rejected with
// DEADLINE_EXCEEDED before any work is done, and a call without a deadline gets a default one so
// no request can hang forever inside the server.
public final class DeadlineInterceptor implements ServerInterceptor {

  private final long defaultMillis;
  private final ScheduledExecutorService scheduler;

  // Creates the interceptor with the default deadline to apply when a client sets none.
  public DeadlineInterceptor(long defaultMillis, ScheduledExecutorService scheduler) {
    this.defaultMillis = defaultMillis;
    this.scheduler = scheduler;
  }

  // Checks or assigns the call deadline before passing the call to the service.
  @Override
  public <Q, R> ServerCall.Listener<Q> interceptCall(
      ServerCall<Q, R> call, Metadata headers, ServerCallHandler<Q, R> next) {
    Context ctx = Context.current();
    Deadline deadline = ctx.getDeadline();
    if (deadline != null && deadline.isExpired()) {
      call.close(
          Status.DEADLINE_EXCEEDED.withDescription("deadline expired before start"),
          new Metadata());
      return new ServerCall.Listener<>() {};
    }
    if (deadline == null) {
      Context.CancellableContext withDeadline =
          ctx.withDeadline(Deadline.after(defaultMillis, TimeUnit.MILLISECONDS), scheduler);
      return Contexts.interceptCall(withDeadline, call, headers, next);
    }
    return next.startCall(call, headers);
  }
}

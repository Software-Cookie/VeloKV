package io.velokv.dashboard;

import java.io.IOException;
import java.util.function.Consumer;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

// JSON and server-sent-event endpoints used by the dashboard page.
@RestController
public class StatusController {

  private final ClusterStatusService service;

  // Creates the controller.
  public StatusController(ClusterStatusService service) {
    this.service = service;
  }

  // Returns the current cluster view as JSON.
  @GetMapping("/api/status")
  public ClusterView status() {
    return service.current();
  }

  // Streams every new cluster view to the browser as a server-sent event.
  @GetMapping(path = "/api/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
  public SseEmitter stream() {
    SseEmitter emitter = new SseEmitter(0L);
    Consumer<ClusterView> listener =
        view -> {
          try {
            emitter.send(SseEmitter.event().name("status").data(view, MediaType.APPLICATION_JSON));
          } catch (IOException | IllegalStateException e) {
            emitter.completeWithError(e);
          }
        };
    service.subscribe(listener);
    emitter.onCompletion(() -> service.unsubscribe(listener));
    emitter.onTimeout(() -> service.unsubscribe(listener));
    emitter.onError(e -> service.unsubscribe(listener));
    listener.accept(service.current());
    return emitter;
  }
}

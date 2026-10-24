package io.velokv.raft.check;

// One client operation in a recorded history.
//   kind      - READ, WRITE or CAS
//   value     - value written (WRITE, CAS new value)
//   expected  - CAS expected value (null = key must be absent)
//   output    - observed result: the value read, "OK", "TRUE" or "FALSE"
//   invoke / complete - virtual times; complete = Long.MAX_VALUE when the outcome is unknown
//   (a write that timed out may or may not have taken effect)
public record Operation(
    int id,
    String client,
    Kind kind,
    String key,
    String value,
    String expected,
    String output,
    long invoke,
    long complete) {

  // The operation types of a single-register-per-key model.
  public enum Kind {
    READ,
    WRITE,
    CAS
  }

  // Returns true if the client never learned the outcome.
  public boolean unknown() {
    return complete == Long.MAX_VALUE;
  }
}

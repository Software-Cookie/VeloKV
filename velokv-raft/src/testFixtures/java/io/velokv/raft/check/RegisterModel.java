package io.velokv.raft.check;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

// The sequential specification of one key: a register holding a string or nothing (null).
// step() returns every state the operation can lead to, given what the client observed. An empty
// list means the observation is impossible in this state.
public final class RegisterModel {

  private RegisterModel() {}

  // Applies an operation to the register and returns the possible next states.
  public static List<String> step(String state, Operation op) {
    List<String> next = new ArrayList<>(2);
    switch (op.kind()) {
      case READ -> {
        if (Objects.equals(state, op.output())) {
          next.add(state);
        }
      }
      case WRITE -> {
        next.add(op.value());
        if (op.unknown()) {
          next.add(state);
        }
      }
      case CAS -> {
        boolean matches = Objects.equals(state, op.expected());
        if (op.unknown()) {
          next.add(matches ? op.value() : state);
          if (matches) {
            next.add(state);
          }
        } else if ("TRUE".equals(op.output()) && matches) {
          next.add(op.value());
        } else if ("FALSE".equals(op.output()) && !matches) {
          next.add(state);
        }
      }
    }
    return next;
  }
}

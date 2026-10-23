package io.velokv.storage.wal;

// The kind of mutation stored in a WAL record, with its one-byte on-disk code.
public enum RecordType {
  PUT((byte) 1),
  DELETE((byte) 2);

  private final byte code;

  RecordType(byte code) {
    this.code = code;
  }

  // Returns the one-byte code written to disk.
  public byte code() {
    return code;
  }

  // Converts the one-byte code read from disk back into the matching record type.
  public static RecordType fromCode(byte code) {
    return switch (code) {
      case 1 -> PUT;
      case 2 -> DELETE;
      default -> throw new IllegalArgumentException("unknown WAL record type " + code);
    };
  }
}

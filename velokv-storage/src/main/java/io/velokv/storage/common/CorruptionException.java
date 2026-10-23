package io.velokv.storage.common;

import java.io.IOException;
import java.io.UncheckedIOException;

// Thrown when on-disk data fails a checksum or has an impossible layout.
public final class CorruptionException extends UncheckedIOException {

  // Creates the exception with a message naming the file and offset.
  public CorruptionException(String message) {
    super(new IOException(message));
  }
}

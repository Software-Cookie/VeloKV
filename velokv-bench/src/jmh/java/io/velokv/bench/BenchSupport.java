package io.velokv.bench;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.stream.Stream;

// Helpers shared by the JMH benchmarks.
final class BenchSupport {

  private BenchSupport() {}

  // Creates a fresh temporary directory for one benchmark trial.
  static Path tempDir(String prefix) {
    try {
      return Files.createTempDirectory(prefix);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  // Deletes a directory tree.
  static void delete(Path dir) {
    try (Stream<Path> walk = Files.walk(dir)) {
      for (Path p : walk.sorted(Comparator.reverseOrder()).toList()) {
        Files.deleteIfExists(p);
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  // Formats key number i as a fixed-width byte key.
  static byte[] key(long i) {
    return String.format("key%012d", i).getBytes(java.nio.charset.StandardCharsets.US_ASCII);
  }
}

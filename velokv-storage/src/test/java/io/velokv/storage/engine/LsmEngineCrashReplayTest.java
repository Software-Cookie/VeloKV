package io.velokv.storage.engine;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.velokv.storage.common.Bytes;
import io.velokv.storage.wal.FsyncPolicy;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class LsmEngineCrashReplayTest {

  @TempDir Path dir;

  // Options with fsync on every write so a crash cannot lose acknowledged writes.
  private EngineOptions options() {
    return EngineOptions.builder(dir).fsyncPolicy(new FsyncPolicy.Always()).build();
  }

  @Test
  void putGetDeleteBasics() {
    try (LsmEngine engine = LsmEngine.open(options())) {
      engine.put(Bytes.utf8("k"), Bytes.utf8("v"));
      assertThat(engine.get(Bytes.utf8("k")))
          .hasValueSatisfying(v -> assertThat(v).isEqualTo(Bytes.utf8("v")));
      engine.delete(Bytes.utf8("k"));
      assertThat(engine.get(Bytes.utf8("k"))).isEmpty();
      assertThat(engine.get(Bytes.utf8("never"))).isEmpty();
    }
  }

  @Test
  void acknowledgedWritesSurviveCrashWithoutClose() {
    LsmEngine crashed = LsmEngine.open(options());
    for (int i = 0; i < 2000; i++) {
      crashed.put(Bytes.utf8("key-" + i), Bytes.utf8("value-" + i));
    }
    for (int i = 0; i < 2000; i += 2) {
      crashed.delete(Bytes.utf8("key-" + i));
    }
    // No close(): the process "dies" here. A new engine replays the WAL from disk.
    try (LsmEngine recovered = LsmEngine.open(options())) {
      for (int i = 0; i < 2000; i++) {
        if (i % 2 == 0) {
          assertThat(recovered.get(Bytes.utf8("key-" + i))).isEmpty();
        } else {
          byte[] expected = Bytes.utf8("value-" + i);
          assertThat(recovered.get(Bytes.utf8("key-" + i)))
              .hasValueSatisfying(v -> assertThat(v).isEqualTo(expected));
        }
      }
    }
  }

  @Test
  void rejectsOversizedKeysAndValues() {
    try (LsmEngine engine = LsmEngine.open(options())) {
      assertThatThrownBy(() -> engine.put(new byte[0], Bytes.utf8("v")))
          .isInstanceOf(IllegalArgumentException.class);
      assertThatThrownBy(() -> engine.put(new byte[LsmEngine.MAX_KEY_BYTES + 1], Bytes.utf8("v")))
          .isInstanceOf(IllegalArgumentException.class);
      assertThatThrownBy(() -> engine.put(Bytes.utf8("k"), new byte[LsmEngine.MAX_VALUE_BYTES + 1]))
          .isInstanceOf(IllegalArgumentException.class);
      engine.put(new byte[LsmEngine.MAX_KEY_BYTES], new byte[LsmEngine.MAX_VALUE_BYTES]);
    }
  }

  @Test
  void closedEngineRejectsCalls() {
    LsmEngine engine = LsmEngine.open(options());
    engine.close();
    engine.close();
    assertThatThrownBy(() -> engine.get(Bytes.utf8("k"))).isInstanceOf(IllegalStateException.class);
  }
}

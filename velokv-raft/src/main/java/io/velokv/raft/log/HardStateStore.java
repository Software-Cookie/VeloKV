package io.velokv.raft.log;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.zip.CRC32C;

// Durable storage for Raft's "hard state": currentTerm and votedFor. Both must be on disk before
// the node answers any RPC, otherwise a crash could let it vote twice in the same term.
//
// The file is replaced atomically: write a temp file, fsync it, rename it over the old one. A
// crash at any point leaves either the old or the new state, never a mix.
public final class HardStateStore {

  // Current term and the candidate voted for in that term (null if none).
  public record HardState(long term, String votedFor) {
    // The state of a brand-new node.
    public static final HardState INITIAL = new HardState(0, null);
  }

  private final Path file;
  private final boolean fsync;
  private HardState state;

  private HardStateStore(Path file, boolean fsync, HardState state) {
    this.file = file;
    this.fsync = fsync;
    this.state = state;
  }

  // Keeps the state in memory only (used by the deterministic simulator, where the object itself
  // plays the role of the disk and survives simulated crashes).
  public static HardStateStore inMemory() {
    return new HardStateStore(null, false, HardState.INITIAL);
  }

  // Loads term and vote from dir/raft.state, or starts at term 0 with no vote.
  public static HardStateStore open(Path dir, boolean fsync) {
    Path file = dir.resolve("raft.state");
    try {
      Files.createDirectories(dir);
      if (!Files.exists(file)) {
        return new HardStateStore(file, fsync, HardState.INITIAL);
      }
      return new HardStateStore(file, fsync, decode(Files.readAllBytes(file)));
    } catch (IOException e) {
      throw new UncheckedIOException("cannot read " + file, e);
    }
  }

  // Returns the latest saved state.
  public HardState load() {
    return state;
  }

  // Saves a new term and vote together and makes them durable before returning.
  public void save(HardState next) {
    if (file != null) {
      writeAtomically(encode(next));
    }
    state = next;
  }

  // Serializes the state with a trailing CRC32C.
  private static byte[] encode(HardState s) {
    byte[] vote =
        s.votedFor() == null ? new byte[0] : s.votedFor().getBytes(StandardCharsets.UTF_8);
    ByteBuffer buf = ByteBuffer.allocate(8 + 4 + vote.length + 4);
    buf.putLong(s.term()).putInt(s.votedFor() == null ? -1 : vote.length).put(vote);
    CRC32C crc = new CRC32C();
    crc.update(buf.array(), 0, buf.position());
    buf.putInt((int) crc.getValue());
    return buf.array();
  }

  // Parses and verifies a saved state.
  private static HardState decode(byte[] bytes) {
    ByteBuffer buf = ByteBuffer.wrap(bytes);
    long term = buf.getLong();
    int voteLength = buf.getInt();
    String vote = null;
    if (voteLength >= 0) {
      byte[] v = new byte[voteLength];
      buf.get(v);
      vote = new String(v, StandardCharsets.UTF_8);
    }
    CRC32C crc = new CRC32C();
    crc.update(bytes, 0, buf.position());
    if (buf.getInt() != (int) crc.getValue()) {
      throw new IllegalStateException("raft.state checksum mismatch");
    }
    return new HardState(term, vote);
  }

  // Writes bytes to a temp file, fsyncs, and renames it over the real file.
  private void writeAtomically(byte[] bytes) {
    Path tmp = file.resolveSibling(file.getFileName() + ".tmp");
    try (FileChannel ch =
        FileChannel.open(
            tmp,
            StandardOpenOption.CREATE,
            StandardOpenOption.TRUNCATE_EXISTING,
            StandardOpenOption.WRITE)) {
      ch.write(ByteBuffer.wrap(bytes));
      if (fsync) {
        ch.force(true);
      }
    } catch (IOException e) {
      throw new UncheckedIOException("cannot write " + tmp, e);
    }
    try {
      Files.move(tmp, file, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
    } catch (IOException e) {
      throw new UncheckedIOException("cannot replace " + file, e);
    }
  }
}

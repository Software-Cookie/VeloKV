package io.velokv.storage.manifest;

import io.velokv.storage.common.Checksums;
import io.velokv.storage.sstable.SSTableMetadata;
import java.io.DataInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

// The manifest is the source of truth for which SSTables are live. It is an append-only log of
// VersionEdits in a file MANIFEST-<n>, plus a CURRENT file naming the active manifest.
//
// Why: flushes and compactions change several files at once. Logging the edit (fsynced) before
// making the new table set visible makes each change atomic: after a crash, recovery replays the
// manifest and deletes any SSTable it does not list (an orphan from an interrupted job).
//
// When the log grows past a threshold it is rewritten as a single snapshot edit into a new
// manifest file, and CURRENT is switched with an atomic rename.
public final class Manifest implements AutoCloseable {

  static final String CURRENT = "CURRENT";
  static final long REWRITE_BYTES = 4L * 1024 * 1024;

  private final Path dir;
  private final Map<Long, SSTableMetadata> live;
  private final AtomicLong nextFileId;
  private long manifestNumber;
  private FileChannel channel;

  private Manifest(Path dir, Map<Long, SSTableMetadata> live, long nextFileId, long number) {
    this.dir = dir;
    this.live = live;
    this.nextFileId = new AtomicLong(nextFileId);
    this.manifestNumber = number;
  }

  // Reads CURRENT, replays every edit, and returns a manifest positioned for new edits. An empty
  // directory gets a fresh manifest.
  public static Manifest recover(Path dir) {
    try {
      Files.createDirectories(dir);
      Path current = dir.resolve(CURRENT);
      Map<Long, SSTableMetadata> live = new LinkedHashMap<>();
      long nextFileId = 1;
      long number = 0;
      if (Files.exists(current)) {
        String name = Files.readString(current, StandardCharsets.UTF_8).trim();
        number = Long.parseLong(name.substring("MANIFEST-".length()));
        for (VersionEdit edit : readEdits(dir.resolve(name))) {
          apply(live, edit);
          nextFileId = Math.max(nextFileId, edit.nextFileId());
        }
      }
      Manifest m = new Manifest(dir, live, nextFileId, number);
      m.rewrite();
      return m;
    } catch (IOException e) {
      throw new UncheckedIOException("cannot recover manifest in " + dir, e);
    }
  }

  // Reads all complete edits; a torn final record (crash mid-append) is ignored.
  private static List<VersionEdit> readEdits(Path file) throws IOException {
    List<VersionEdit> edits = new ArrayList<>();
    try (InputStream raw = Files.newInputStream(file);
        DataInputStream in = new DataInputStream(raw)) {
      while (true) {
        int length;
        int crc;
        byte[] payload;
        try {
          length = in.readInt();
          crc = in.readInt();
          if (length < 0 || length > 64 * 1024 * 1024) {
            break;
          }
          payload = new byte[length];
          in.readFully(payload);
        } catch (EOFException e) {
          break;
        }
        if (Checksums.crc32c(payload) != crc) {
          break;
        }
        edits.add(VersionEdit.decode(payload));
      }
    }
    return edits;
  }

  // Applies one edit to the live-table map.
  private static void apply(Map<Long, SSTableMetadata> live, VersionEdit edit) {
    for (SSTableMetadata m : edit.added()) {
      live.put(m.fileId(), m);
    }
    for (long id : edit.removed()) {
      live.remove(id);
    }
  }

  // Appends one edit, fsyncs it, and updates the in-memory table set. Callers make the new
  // Version visible only after this returns.
  public synchronized void logEdit(List<SSTableMetadata> added, List<Long> removed) {
    VersionEdit edit = new VersionEdit(added, removed, nextFileId.get());
    try {
      writeFramed(channel, edit.encode());
      channel.force(false);
      apply(live, edit);
      if (channel.size() > REWRITE_BYTES) {
        rewrite();
      }
    } catch (IOException e) {
      throw new UncheckedIOException("cannot write manifest edit", e);
    }
  }

  // Writes a fresh manifest containing only the current state and switches CURRENT to it.
  private void rewrite() throws IOException {
    long newNumber = manifestNumber + 1;
    String name = "MANIFEST-" + newNumber;
    Path file = dir.resolve(name);
    FileChannel ch =
        FileChannel.open(
            file,
            StandardOpenOption.CREATE,
            StandardOpenOption.TRUNCATE_EXISTING,
            StandardOpenOption.WRITE);
    VersionEdit snapshot =
        new VersionEdit(new ArrayList<>(live.values()), List.of(), nextFileId.get());
    writeFramed(ch, snapshot.encode());
    ch.force(true);
    Path tmp = dir.resolve(CURRENT + ".tmp");
    Files.writeString(tmp, name, StandardCharsets.UTF_8);
    try (FileChannel t = FileChannel.open(tmp, StandardOpenOption.WRITE)) {
      t.force(true);
    }
    Files.move(
        tmp,
        dir.resolve(CURRENT),
        StandardCopyOption.ATOMIC_MOVE,
        StandardCopyOption.REPLACE_EXISTING);
    if (channel != null) {
      channel.close();
    }
    Files.deleteIfExists(dir.resolve("MANIFEST-" + manifestNumber));
    channel = ch;
    manifestNumber = newNumber;
  }

  // Writes [length][crc32c][payload] at the channel's current position.
  private static void writeFramed(FileChannel ch, byte[] payload) throws IOException {
    ByteBuffer buf = ByteBuffer.allocate(8 + payload.length);
    buf.putInt(payload.length).putInt(Checksums.crc32c(payload)).put(payload).flip();
    while (buf.hasRemaining()) {
      ch.write(buf);
    }
  }

  // Makes sure future file ids are larger than the given id (used when ingesting files).
  public void reserveFileIdsUpTo(long id) {
    nextFileId.accumulateAndGet(id + 1, Math::max);
  }

  // Returns the next unique file id for a new SSTable.
  public long nextFileId() {
    return nextFileId.getAndIncrement();
  }

  // Returns the metadata of every live table.
  public synchronized Collection<SSTableMetadata> liveTables() {
    return List.copyOf(live.values());
  }

  // Returns the number of the active manifest file, for tests.
  synchronized long manifestNumber() {
    return manifestNumber;
  }

  // Closes the manifest file.
  @Override
  public synchronized void close() {
    try {
      if (channel != null && channel.isOpen()) {
        channel.close();
      }
    } catch (IOException e) {
      throw new UncheckedIOException("cannot close manifest", e);
    }
  }
}

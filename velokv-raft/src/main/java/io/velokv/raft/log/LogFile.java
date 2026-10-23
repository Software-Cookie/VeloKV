package io.velokv.raft.log;

import java.io.BufferedInputStream;
import java.io.DataInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.zip.CRC32C;

// On-disk form of the Raft log: an append-only file of checksummed records.
//   APPEND(entry)        - a new entry at the end
//   TRUNCATE(fromIndex)  - entries from this index on were removed (conflict resolution)
//   BASE(index, term)    - everything up to index is covered by a snapshot
// Replaying the records rebuilds the log. After a snapshot the file is rewritten (temp file +
// atomic rename) so it only holds the base record and the remaining entries.
final class LogFile implements AutoCloseable {

  static final byte APPEND = 1;
  static final byte TRUNCATE = 2;
  static final byte BASE = 3;

  // The rebuilt log content.
  record Loaded(long baseIndex, long baseTerm, List<LogEntry> entries) {}

  private final Path path;
  private final boolean fsync;
  private FileChannel channel;

  private LogFile(Path path, boolean fsync, FileChannel channel) {
    this.path = path;
    this.fsync = fsync;
    this.channel = channel;
  }

  // Opens (or creates) dir/raft.log for appending.
  static LogFile open(Path dir, boolean fsync) {
    Path path = dir.resolve("raft.log");
    try {
      Files.createDirectories(dir);
      FileChannel ch =
          FileChannel.open(
              path, StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.READ);
      ch.position(ch.size());
      return new LogFile(path, fsync, ch);
    } catch (IOException e) {
      throw new UncheckedIOException("cannot open " + path, e);
    }
  }

  // Replays all complete records; a torn tail from a crash is cut off.
  Loaded load() {
    long baseIndex = 0;
    long baseTerm = 0;
    List<LogEntry> entries = new ArrayList<>();
    long validBytes = 0;
    try (InputStream raw = Files.newInputStream(path);
        DataInputStream in = new DataInputStream(new BufferedInputStream(raw, 1 << 16))) {
      while (true) {
        byte[] payload = readRecord(in);
        if (payload == null) {
          break;
        }
        validBytes += 8 + payload.length;
        ByteBuffer buf = ByteBuffer.wrap(payload);
        switch (buf.get()) {
          case APPEND -> entries.add(decodeEntry(buf));
          case TRUNCATE -> {
            long from = buf.getLong();
            int keep = (int) Math.max(0, from - baseIndex - 1);
            entries.subList(Math.min(keep, entries.size()), entries.size()).clear();
          }
          case BASE -> {
            baseIndex = buf.getLong();
            baseTerm = buf.getLong();
            entries.clear();
          }
          default -> throw new IllegalStateException("unknown raft log record in " + path);
        }
      }
      if (validBytes < channel.size()) {
        channel.truncate(validBytes);
        channel.position(validBytes);
      }
    } catch (IOException e) {
      throw new UncheckedIOException("cannot read " + path, e);
    }
    return new Loaded(baseIndex, baseTerm, entries);
  }

  // Reads one framed record, or returns null at end of file or at a torn / corrupt record.
  private static byte[] readRecord(DataInputStream in) throws IOException {
    try {
      int length = in.readInt();
      int crc = in.readInt();
      if (length <= 0 || length > 64 * 1024 * 1024) {
        return null;
      }
      byte[] payload = new byte[length];
      in.readFully(payload);
      CRC32C c = new CRC32C();
      c.update(payload);
      return (int) c.getValue() == crc ? payload : null;
    } catch (EOFException e) {
      return null;
    }
  }

  // Appends entries as APPEND records and fsyncs once for the whole batch (group commit).
  void append(List<LogEntry> entries) {
    List<byte[]> payloads = new ArrayList<>(entries.size());
    for (LogEntry e : entries) {
      payloads.add(encodeEntry(e));
    }
    writeRecords(channel, payloads);
    sync(channel);
  }

  // Records that entries from the index on were removed.
  void truncate(long fromIndex) {
    writeRecords(channel, List.of(ByteBuffer.allocate(9).put(TRUNCATE).putLong(fromIndex).array()));
    sync(channel);
  }

  // Replaces the file with a BASE record followed by the given entries.
  void rewrite(long baseIndex, long baseTerm, List<LogEntry> entries) {
    Path tmp = path.resolveSibling("raft.log.tmp");
    try (FileChannel ch =
        FileChannel.open(
            tmp,
            StandardOpenOption.CREATE,
            StandardOpenOption.TRUNCATE_EXISTING,
            StandardOpenOption.WRITE)) {
      List<byte[]> payloads = new ArrayList<>(entries.size() + 1);
      payloads.add(ByteBuffer.allocate(17).put(BASE).putLong(baseIndex).putLong(baseTerm).array());
      for (LogEntry e : entries) {
        payloads.add(encodeEntry(e));
      }
      writeRecords(ch, payloads);
      ch.force(true);
    } catch (IOException e) {
      throw new UncheckedIOException("cannot rewrite " + path, e);
    }
    try {
      channel.close();
      Files.move(tmp, path, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
      channel = FileChannel.open(path, StandardOpenOption.WRITE, StandardOpenOption.READ);
      channel.position(channel.size());
    } catch (IOException e) {
      throw new UncheckedIOException("cannot replace " + path, e);
    }
  }

  // Serializes an entry as an APPEND payload.
  private static byte[] encodeEntry(LogEntry e) {
    ByteBuffer buf = ByteBuffer.allocate(1 + 8 + 8 + 1 + 4 + e.data().length);
    buf.put(APPEND).putLong(e.index()).putLong(e.term()).put((byte) e.type().ordinal());
    buf.putInt(e.data().length).put(e.data());
    return buf.array();
  }

  // Parses an APPEND payload (after its type byte).
  private static LogEntry decodeEntry(ByteBuffer buf) {
    long index = buf.getLong();
    long term = buf.getLong();
    LogEntry.Type type = LogEntry.Type.values()[buf.get()];
    byte[] data = new byte[buf.getInt()];
    buf.get(data);
    return new LogEntry(index, term, type, data);
  }

  // Writes [length][crc][payload] frames in one buffer.
  private static void writeRecords(FileChannel ch, List<byte[]> payloads) {
    int total = 0;
    for (byte[] p : payloads) {
      total += 8 + p.length;
    }
    ByteBuffer buf = ByteBuffer.allocate(total);
    for (byte[] p : payloads) {
      CRC32C crc = new CRC32C();
      crc.update(p);
      buf.putInt(p.length).putInt((int) crc.getValue()).put(p);
    }
    buf.flip();
    try {
      while (buf.hasRemaining()) {
        ch.write(buf);
      }
    } catch (IOException e) {
      throw new UncheckedIOException("raft log write failed", e);
    }
  }

  // Forces written bytes to disk when fsync is enabled.
  private void sync(FileChannel ch) {
    if (!fsync) {
      return;
    }
    try {
      ch.force(false);
    } catch (IOException e) {
      throw new UncheckedIOException("raft log fsync failed", e);
    }
  }

  // Closes the file.
  @Override
  public void close() {
    try {
      channel.close();
    } catch (IOException e) {
      throw new UncheckedIOException("cannot close " + path, e);
    }
  }
}

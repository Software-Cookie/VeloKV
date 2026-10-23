package io.velokv.storage.wal;

import io.velokv.storage.common.Checksums;
import io.velokv.storage.common.CorruptionException;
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
import java.nio.file.StandardOpenOption;
import java.util.function.Consumer;

// One WAL file, named after the sequence number of its first record, e.g. 00000000000000000001.wal.
// Not thread-safe: WriteAheadLog serializes access.
public final class WalSegment implements AutoCloseable {

  private final Path path;
  private final long firstSequence;
  private final FileChannel channel;
  private long size;

  private WalSegment(Path path, long firstSequence, FileChannel channel, long size) {
    this.path = path;
    this.firstSequence = firstSequence;
    this.channel = channel;
    this.size = size;
  }

  // Returns the file name used for a segment starting at the given sequence number.
  public static String fileName(long firstSequence) {
    return String.format("%020d.wal", firstSequence);
  }

  // Opens an existing segment file or creates a new one for appending.
  public static WalSegment open(Path path, long firstSequence) {
    try {
      FileChannel ch =
          FileChannel.open(
              path, StandardOpenOption.CREATE, StandardOpenOption.READ, StandardOpenOption.WRITE);
      long size = ch.size();
      ch.position(size);
      return new WalSegment(path, firstSequence, ch, size);
    } catch (IOException e) {
      throw new UncheckedIOException("cannot open WAL segment " + path, e);
    }
  }

  // Writes one encoded record at the end of the file and returns the new file size.
  public long append(WalRecord record) {
    ByteBuffer buf = record.encode();
    try {
      while (buf.hasRemaining()) {
        channel.write(buf);
      }
    } catch (IOException e) {
      throw new UncheckedIOException("WAL append failed on " + path, e);
    }
    size += record.encodedSize();
    return size;
  }

  // Forces all written bytes to the physical disk using channel force.
  public void sync() {
    try {
      channel.force(false);
    } catch (IOException e) {
      throw new UncheckedIOException("WAL fsync failed on " + path, e);
    }
  }

  // Returns the current size of the segment file in bytes.
  public long size() {
    return size;
  }

  // Returns the sequence number of the first record in this segment.
  public long firstSequence() {
    return firstSequence;
  }

  // Returns the file path of this segment.
  public Path path() {
    return path;
  }

  // Reads every valid record from the start. A torn or corrupt tail is reported by returning
  // the offset of the first bad byte; a clean file returns its full size.
  public long readAll(Consumer<WalRecord> consumer) {
    long offset = 0;
    try (InputStream raw = Files.newInputStream(path);
        DataInputStream in = new DataInputStream(new BufferedInputStream(raw, 1 << 16))) {
      while (offset < size) {
        WalRecord record = readOne(in, size - offset);
        if (record == null) {
          break;
        }
        consumer.accept(record);
        offset += record.encodedSize();
      }
    } catch (IOException e) {
      throw new UncheckedIOException("WAL read failed on " + path, e);
    }
    return offset;
  }

  // Reads one record, returning null if the remaining bytes are a torn or corrupt record.
  private static WalRecord readOne(DataInputStream in, long remaining) throws IOException {
    if (remaining < WalRecord.HEADER_BYTES) {
      return null;
    }
    int length;
    int crc;
    byte[] payload;
    try {
      length = in.readInt();
      crc = in.readInt();
      if (length <= 0 || length > remaining - WalRecord.HEADER_BYTES) {
        return null;
      }
      payload = new byte[length];
      in.readFully(payload);
    } catch (EOFException e) {
      return null;
    }
    if (Checksums.crc32c(payload) != crc) {
      return null;
    }
    try {
      return WalRecord.decodePayload(payload);
    } catch (CorruptionException | IllegalArgumentException e) {
      return null;
    }
  }

  // Cuts the file at the given offset so a half-written last record is removed.
  public void truncateAt(long offset) {
    try {
      channel.truncate(offset);
      channel.force(true);
      size = offset;
    } catch (IOException e) {
      throw new UncheckedIOException("WAL truncate failed on " + path, e);
    } finally {
      reposition();
    }
  }

  // Moves the write position back to the end of the file after a read.
  private void reposition() {
    try {
      channel.position(size);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  // Flushes and closes the underlying file channel.
  @Override
  public void close() {
    try {
      if (channel.isOpen()) {
        channel.force(false);
        channel.close();
      }
    } catch (IOException e) {
      throw new UncheckedIOException("WAL close failed on " + path, e);
    }
  }
}

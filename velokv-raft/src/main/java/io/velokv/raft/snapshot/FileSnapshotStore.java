package io.velokv.raft.snapshot;

import java.io.BufferedOutputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.RandomAccessFile;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.stream.Stream;

// Snapshots as files named snap-<index>-<term>.bin. A snapshot is written to a .tmp file, fsynced
// and atomically renamed, so a crash never leaves a half-written snapshot that looks complete.
public final class FileSnapshotStore implements SnapshotStore {

  private final Path dir;

  // Creates the store in the given directory (created if missing; temp files are cleaned up).
  public FileSnapshotStore(Path dir) {
    this.dir = dir;
    try {
      Files.createDirectories(dir);
      try (Stream<Path> files = Files.list(dir)) {
        for (Path p : files.filter(f -> f.toString().endsWith(".tmp")).toList()) {
          Files.delete(p);
        }
      }
    } catch (IOException e) {
      throw new UncheckedIOException("cannot prepare snapshot dir " + dir, e);
    }
  }

  // Returns the file name for a snapshot.
  static String fileName(long index, long term) {
    return String.format("snap-%020d-%020d.bin", index, term);
  }

  // Lists committed snapshots, newest (highest index) first.
  private List<Meta> list() {
    try (Stream<Path> files = Files.list(dir)) {
      return files
          .map(p -> p.getFileName().toString())
          .filter(n -> n.startsWith("snap-") && n.endsWith(".bin"))
          .map(
              n -> {
                String[] parts = n.substring(5, n.length() - 4).split("-");
                long index = Long.parseLong(parts[0]);
                long term = Long.parseLong(parts[1]);
                try {
                  return new Meta(index, term, Files.size(dir.resolve(n)));
                } catch (IOException e) {
                  throw new UncheckedIOException(e);
                }
              })
          .sorted(Comparator.comparingLong(Meta::index).reversed())
          .toList();
    } catch (IOException e) {
      throw new UncheckedIOException("cannot list snapshots in " + dir, e);
    }
  }

  // Returns the newest committed snapshot.
  @Override
  public Optional<Meta> latest() {
    List<Meta> all = list();
    return all.isEmpty() ? Optional.empty() : Optional.of(all.get(0));
  }

  // Starts writing a snapshot file.
  @Override
  public Writer begin(long index, long term) {
    Path tmp = dir.resolve(fileName(index, term) + ".tmp");
    try {
      FileOutputStream file = new FileOutputStream(tmp.toFile());
      return new FileWriter(index, term, tmp, file);
    } catch (IOException e) {
      throw new UncheckedIOException("cannot create " + tmp, e);
    }
  }

  // Opens the newest snapshot.
  @Override
  public InputStream openLatest() {
    Meta m = latest().orElseThrow(() -> new IllegalStateException("no snapshot"));
    try {
      return Files.newInputStream(dir.resolve(fileName(m.index(), m.term())));
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  // Reads one chunk of a snapshot file.
  @Override
  public byte[] readChunk(Meta meta, long offset, int maxBytes) {
    Path p = dir.resolve(fileName(meta.index(), meta.term()));
    try (RandomAccessFile f = new RandomAccessFile(p.toFile(), "r")) {
      int n = (int) Math.max(0, Math.min(maxBytes, f.length() - offset));
      byte[] out = new byte[n];
      f.seek(offset);
      f.readFully(out);
      return out;
    } catch (IOException e) {
      throw new UncheckedIOException("cannot read snapshot " + p, e);
    }
  }

  // A snapshot file being written.
  private final class FileWriter implements Writer {
    private final long index;
    private final long term;
    private final Path tmp;
    private final FileOutputStream file;
    private final CountingStream stream;

    FileWriter(long index, long term, Path tmp, FileOutputStream file) {
      this.index = index;
      this.term = term;
      this.tmp = tmp;
      this.file = file;
      this.stream = new CountingStream(new BufferedOutputStream(file, 1 << 16));
    }

    // Returns the counting output stream.
    @Override
    public OutputStream stream() {
      return stream;
    }

    // Returns bytes written so far.
    @Override
    public long bytesWritten() {
      return stream.count;
    }

    // Returns the covered index.
    @Override
    public long index() {
      return index;
    }

    // Returns the covered term.
    @Override
    public long term() {
      return term;
    }

    // Fsyncs, renames into place, and deletes every other snapshot.
    @Override
    public Meta commit() {
      Path target = dir.resolve(fileName(index, term));
      try {
        stream.flush();
        file.getFD().sync();
        stream.close();
        Files.move(
            tmp, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        for (Meta old : list()) {
          if (old.index() != index || old.term() != term) {
            Files.deleteIfExists(dir.resolve(fileName(old.index(), old.term())));
          }
        }
        return new Meta(index, term, Files.size(target));
      } catch (IOException e) {
        throw new UncheckedIOException("cannot commit snapshot " + target, e);
      }
    }

    // Closes and deletes the temp file.
    @Override
    public void abort() {
      try {
        stream.close();
        Files.deleteIfExists(tmp);
      } catch (IOException e) {
        throw new UncheckedIOException("cannot abort snapshot " + tmp, e);
      }
    }
  }

  // An output stream that counts bytes.
  static final class CountingStream extends OutputStream {
    private final OutputStream out;
    long count;

    CountingStream(OutputStream out) {
      this.out = out;
    }

    // Writes one byte.
    @Override
    public void write(int b) throws IOException {
      out.write(b);
      count++;
    }

    // Writes a byte range.
    @Override
    public void write(byte[] b, int off, int len) throws IOException {
      out.write(b, off, len);
      count += len;
    }

    // Flushes the underlying stream.
    @Override
    public void flush() throws IOException {
      out.flush();
    }

    // Closes the underlying stream.
    @Override
    public void close() throws IOException {
      out.close();
    }
  }
}

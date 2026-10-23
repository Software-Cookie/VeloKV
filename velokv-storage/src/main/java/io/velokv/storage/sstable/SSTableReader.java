package io.velokv.storage.sstable;

import io.velokv.storage.bloom.BloomFilter;
import io.velokv.storage.cache.LruBlockCache;
import io.velokv.storage.common.Bytes;
import io.velokv.storage.common.CorruptionException;
import io.velokv.storage.common.Entry;
import io.velokv.storage.common.KeyEntry;
import io.velokv.storage.engine.LookupResult;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Iterator;
import java.util.NoSuchElementException;
import java.util.concurrent.atomic.AtomicInteger;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

// Reads one immutable SSTable. The footer, sparse index, Bloom filter and metadata stay in memory;
// data blocks are read on demand with positional reads, which are thread-safe, so one reader is
// shared by all threads.
//
// Point lookup cost: one Bloom check (no I/O), one binary search in the index (no I/O), at most
// one block read (or a cache hit), one binary search inside the block.
//
// Lifetime: tables are reference counted. Every engine Version that lists the table holds one
// reference. Compaction marks replaced tables obsolete; the file is closed and deleted only when
// the last reference is released, so in-flight reads and scans never see a vanished file.
public final class SSTableReader implements AutoCloseable {

  private static final Logger LOG = LoggerFactory.getLogger(SSTableReader.class);

  private final Path path;
  private final FileChannel channel;
  private final SparseIndex index;
  private final BloomFilter bloom;
  private final SSTableMetadata metadata;
  private final LruBlockCache cache;
  private final AtomicInteger refs = new AtomicInteger();
  private volatile boolean obsolete;

  private SSTableReader(
      Path path,
      FileChannel channel,
      SparseIndex index,
      BloomFilter bloom,
      SSTableMetadata meta,
      LruBlockCache cache) {
    this.path = path;
    this.channel = channel;
    this.index = index;
    this.bloom = bloom;
    this.metadata = meta;
    this.cache = cache;
  }

  // Opens a table without a block cache.
  public static SSTableReader open(Path path) {
    return open(path, null);
  }

  // Opens the file, reads and validates the footer, then loads the index, filter and metadata.
  // Data blocks are cached in the given cache when it is not null.
  public static SSTableReader open(Path path, LruBlockCache cache) {
    FileChannel ch = null;
    try {
      ch = FileChannel.open(path, StandardOpenOption.READ);
      long size = ch.size();
      if (size < Footer.ENCODED_BYTES) {
        throw new CorruptionException(path + " is too small to be an SSTable");
      }
      Footer footer = Footer.decode(read(ch, size - Footer.ENCODED_BYTES, Footer.ENCODED_BYTES));
      SparseIndex index = SparseIndex.decode(Blocks.open(read(ch, footer.index()), "index"));
      BloomFilter bloom = BloomFilter.deserialize(Blocks.open(read(ch, footer.bloom()), "bloom"));
      byte[] metaBytes = Blocks.open(read(ch, footer.meta()), "meta");
      SSTableMetadata meta = SSTableMetadata.decode(ByteBuffer.wrap(metaBytes)).withFileSize(size);
      return new SSTableReader(path, ch, index, bloom, meta, cache);
    } catch (IOException e) {
      closeQuietly(ch);
      throw new UncheckedIOException("cannot open SSTable " + path, e);
    } catch (RuntimeException e) {
      closeQuietly(ch);
      throw e;
    }
  }

  // Checks the key range and Bloom filter, finds the block via the index, and searches it.
  public LookupResult get(byte[] key) {
    if (Bytes.compare(key, metadata.minKey()) < 0 || Bytes.compare(key, metadata.maxKey()) > 0) {
      return LookupResult.Absent.INSTANCE;
    }
    if (!bloom.mightContain(key)) {
      return LookupResult.Absent.INSTANCE;
    }
    int blockIndex = index.findBlock(key);
    if (blockIndex < 0) {
      return LookupResult.Absent.INSTANCE;
    }
    Entry e = readBlock(blockIndex).get(key);
    if (e == null) {
      return LookupResult.Absent.INSTANCE;
    }
    return switch (e) {
      case Entry.Value v -> new LookupResult.Found(v.bytes());
      case Entry.Tombstone t -> LookupResult.Deleted.INSTANCE;
    };
  }

  // Returns true if the Bloom filter says the key may be present.
  public boolean mightContain(byte[] key) {
    return bloom.mightContain(key);
  }

  // Returns a sorted iterator over [start, end) that loads blocks lazily; empty end = unbounded.
  public Iterator<KeyEntry> iterator(byte[] start, byte[] end) {
    return new Iterator<>() {
      private int blockIndex = index.findBlock(start);
      private BlockReader block;
      private int entryIndex;
      private KeyEntry next = blockIndex < 0 ? null : seekFirst();

      // Loads the first block and positions on the first key >= start.
      private KeyEntry seekFirst() {
        block = readBlock(blockIndex);
        entryIndex = block.lowerBound(start);
        return advance();
      }

      // Moves to the next entry inside the range, crossing block boundaries as needed.
      private KeyEntry advance() {
        while (entryIndex >= block.size()) {
          blockIndex++;
          if (blockIndex >= index.size()) {
            return null;
          }
          block = readBlock(blockIndex);
          entryIndex = 0;
        }
        KeyEntry e = block.entryAt(entryIndex++);
        if (end.length > 0 && Bytes.compare(e.key(), end) >= 0) {
          return null;
        }
        return e;
      }

      // Returns true while an entry inside the range is buffered.
      @Override
      public boolean hasNext() {
        return next != null;
      }

      // Returns the buffered entry and loads the following one.
      @Override
      public KeyEntry next() {
        if (next == null) {
          throw new NoSuchElementException();
        }
        KeyEntry current = next;
        next = advance();
        return current;
      }
    };
  }

  // Returns the data block at the index position, from the cache when possible.
  BlockReader readBlock(int blockIndex) {
    BlockHandle handle = index.handle(blockIndex);
    LruBlockCache.Key key =
        cache == null ? null : new LruBlockCache.Key(metadata.fileId(), handle.offset());
    if (key != null) {
      BlockReader cached = cache.get(key);
      if (cached != null) {
        return cached;
      }
    }
    try {
      BlockReader block = BlockReader.parse(read(channel, handle));
      if (key != null) {
        cache.put(key, block);
      }
      return block;
    } catch (IOException e) {
      throw new UncheckedIOException("read failed on " + path, e);
    }
  }

  // Adds a reference; called when a Version that lists this table is created.
  public void ref() {
    refs.incrementAndGet();
  }

  // Drops a reference; the last one closes the file and deletes it if it is obsolete.
  public void unref() {
    int left = refs.decrementAndGet();
    if (left > 0) {
      return;
    }
    if (left < 0) {
      throw new IllegalStateException("SSTable reference count below zero: " + path);
    }
    close();
    if (cache != null) {
      cache.invalidateFile(metadata.fileId());
    }
    if (obsolete) {
      try {
        Files.deleteIfExists(path);
      } catch (IOException e) {
        LOG.warn("cannot delete obsolete SSTable {}", path, e);
      }
    }
  }

  // Marks the table as replaced by compaction so its file is deleted when no longer used.
  public void markObsolete() {
    obsolete = true;
  }

  // Returns the current reference count, for tests.
  int refCount() {
    return refs.get();
  }

  // Reads the bytes a handle points at.
  private static byte[] read(FileChannel ch, BlockHandle handle) throws IOException {
    return read(ch, handle.offset(), handle.size());
  }

  // Reads exactly length bytes at the position with positional (thread-safe) reads.
  private static byte[] read(FileChannel ch, long position, int length) throws IOException {
    if (length < 0 || position < 0 || position + length > ch.size()) {
      throw new CorruptionException("block handle points outside the file");
    }
    ByteBuffer buf = ByteBuffer.allocate(length);
    while (buf.hasRemaining()) {
      int n = ch.read(buf, position + buf.position());
      if (n < 0) {
        throw new CorruptionException("unexpected end of SSTable");
      }
    }
    return buf.array();
  }

  // Returns the metadata of this table.
  public SSTableMetadata metadata() {
    return metadata;
  }

  // Returns the number of data blocks.
  public int blockCount() {
    return index.size();
  }

  // Returns the file path of this table.
  public Path path() {
    return path;
  }

  // Closes a channel, ignoring errors, used while unwinding a failed open.
  private static void closeQuietly(FileChannel ch) {
    if (ch == null) {
      return;
    }
    try {
      ch.close();
    } catch (IOException ignored) {
      // Already failing; the original exception is the useful one.
    }
  }

  // Closes the file channel. Engines release tables through unref() instead.
  @Override
  public void close() {
    try {
      channel.close();
    } catch (IOException e) {
      throw new UncheckedIOException("cannot close " + path, e);
    }
  }
}

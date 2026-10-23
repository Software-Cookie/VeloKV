package io.velokv.storage.sstable;

import io.velokv.storage.bloom.BloomFilter;
import io.velokv.storage.common.Bytes;
import io.velokv.storage.common.Entry;
import java.io.BufferedOutputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;

// Writes one SSTable. File layout (see ADR-002):
//   [data block 0][data block 1]...[index block][bloom block][meta block][footer]
// The file is written to "<name>.tmp", fsynced, then atomically renamed, so a crash never leaves
// a half-written table that looks valid.
//
// Complexity: O(total bytes) time; memory holds one data block plus the index and Bloom filter.
public final class SSTableWriter implements AutoCloseable {

  private final Path tmpPath;
  private final Path finalPath;
  private final long fileId;
  private final FileOutputStream file;
  private final BufferedOutputStream out;
  private final BlockBuilder block;
  private final SparseIndex index = new SparseIndex();
  private final BloomFilter bloom;
  private long offset;
  private long entries;
  private long tombstones;
  private byte[] minKey;
  private byte[] maxKey;
  private boolean done;

  private SSTableWriter(
      Path dir, long fileId, long expectedKeys, int blockSize, double falsePositiveRate)
      throws IOException {
    this.fileId = fileId;
    this.finalPath = dir.resolve(SSTableMetadata.fileName(fileId));
    this.tmpPath = dir.resolve(SSTableMetadata.fileName(fileId) + ".tmp");
    this.file = new FileOutputStream(tmpPath.toFile());
    this.out = new BufferedOutputStream(file, 1 << 16);
    this.block = new BlockBuilder(blockSize);
    this.bloom = BloomFilter.create(expectedKeys, falsePositiveRate);
  }

  // Creates a temporary file and sizes a Bloom filter for the expected number of keys.
  public static SSTableWriter create(
      Path dir, long fileId, long expectedKeys, int blockSize, double falsePositiveRate) {
    try {
      Files.createDirectories(dir);
      return new SSTableWriter(dir, fileId, expectedKeys, blockSize, falsePositiveRate);
    } catch (IOException e) {
      throw new UncheckedIOException("cannot create SSTable " + fileId, e);
    }
  }

  // Adds one sorted entry to the current block, the Bloom filter and the key range.
  public void add(byte[] key, Entry entry) {
    if (maxKey != null && Bytes.compare(maxKey, key) >= 0) {
      throw new IllegalArgumentException("SSTable keys must be strictly increasing");
    }
    block.add(key, entry);
    bloom.add(key);
    if (minKey == null) {
      minKey = key;
    }
    maxKey = key;
    entries++;
    if (entry instanceof Entry.Tombstone) {
      tombstones++;
    }
    if (block.isFull()) {
      flushBlock();
    }
  }

  // Writes the current block to disk and records its handle in the sparse index.
  public void flushBlock() {
    if (block.isEmpty()) {
      return;
    }
    byte[] lastKey = block.lastKey();
    BlockHandle handle = writeRaw(block.finish());
    index.add(lastKey, handle);
    block.reset();
  }

  // Writes the last block, the index, the filter and the footer, fsyncs, and renames the file
  // into place. maxSequence records how new the data is.
  public SSTableMetadata finish(long maxSequence) {
    if (entries == 0) {
      abort();
      throw new IllegalStateException("cannot write an empty SSTable");
    }
    flushBlock();
    BlockHandle indexHandle = writeRaw(Blocks.seal(index.encode()));
    BlockHandle bloomHandle = writeRaw(Blocks.seal(bloom.serialize()));
    SSTableMetadata meta =
        new SSTableMetadata(fileId, 0, entries, tombstones, minKey, maxKey, maxSequence);
    ByteBuffer metaBuf = ByteBuffer.allocate(meta.encodedSize());
    meta.encode(metaBuf);
    BlockHandle metaHandle = writeRaw(Blocks.seal(metaBuf.array()));
    writeRaw(new Footer(indexHandle, bloomHandle, metaHandle).encode());
    try {
      out.flush();
      file.getFD().sync();
      out.close();
      Files.move(tmpPath, finalPath, StandardCopyOption.ATOMIC_MOVE);
    } catch (IOException e) {
      abort();
      throw new UncheckedIOException("cannot finish SSTable " + finalPath, e);
    }
    done = true;
    return meta.withFileSize(offset);
  }

  // Appends bytes to the file and returns the handle that points at them.
  private BlockHandle writeRaw(byte[] bytes) {
    try {
      out.write(bytes);
    } catch (IOException e) {
      throw new UncheckedIOException("SSTable write failed on " + tmpPath, e);
    }
    BlockHandle handle = new BlockHandle(offset, bytes.length);
    offset += bytes.length;
    return handle;
  }

  // Deletes the temporary file when writing fails.
  public void abort() {
    done = true;
    try {
      out.close();
    } catch (IOException ignored) {
      // The file is being discarded; a close error changes nothing.
    }
    try {
      Files.deleteIfExists(tmpPath);
    } catch (IOException e) {
      throw new UncheckedIOException("cannot delete " + tmpPath, e);
    }
  }

  // Aborts the write if finish() was never called.
  @Override
  public void close() {
    if (!done) {
      abort();
    }
  }
}

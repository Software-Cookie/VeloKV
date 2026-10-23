package io.velokv.storage.engine;

import io.velokv.storage.cache.LruBlockCache;
import io.velokv.storage.manifest.Manifest;
import io.velokv.storage.memtable.MemTable;
import io.velokv.storage.sstable.SSTableMetadata;
import io.velokv.storage.sstable.SSTableReader;
import io.velokv.storage.wal.WalRecord;
import io.velokv.storage.wal.WriteAheadLog;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

// Rebuilds an engine's state from disk at startup:
//   1. replay the manifest to learn which SSTables are live;
//   2. delete orphan SSTables (written by a job that crashed before logging its edit) and temp
// files;
//   3. open the live tables, newest first by max sequence number;
//   4. replay WAL records newer than any flushed table into a fresh memtable.
final class Recovery {

  private static final Logger LOG = LoggerFactory.getLogger(Recovery.class);

  // Everything the engine needs to start.
  record Result(
      Manifest manifest,
      WriteAheadLog wal,
      LruBlockCache cache,
      MemTable memTable,
      List<SSTableReader> tables,
      long nextSequence) {}

  private Recovery() {}

  // Runs all recovery steps and returns the reconstructed state.
  static Result run(EngineOptions options) {
    Path sstDir = options.sstDir();
    try {
      Files.createDirectories(sstDir);
    } catch (IOException e) {
      throw new UncheckedIOException("cannot create " + sstDir, e);
    }
    Manifest manifest = Manifest.recover(sstDir);
    LruBlockCache cache =
        options.blockCacheBytes() > 0 ? new LruBlockCache(options.blockCacheBytes()) : null;
    Set<String> live =
        manifest.liveTables().stream().map(SSTableMetadata::fileName).collect(Collectors.toSet());
    deleteOrphans(sstDir, live);
    List<SSTableReader> tables = new ArrayList<>();
    for (String name : live) {
      tables.add(SSTableReader.open(sstDir.resolve(name), cache));
    }
    tables.sort(
        Comparator.comparingLong((SSTableReader t) -> t.metadata().maxSequence()).reversed());
    long tableMaxSeq = tables.stream().mapToLong(t -> t.metadata().maxSequence()).max().orElse(0);
    MemTable memTable = new MemTable();
    WriteAheadLog wal = null;
    long maxSeq = tableMaxSeq;
    if (options.walEnabled()) {
      wal = WriteAheadLog.open(options.walOptions(), tableMaxSeq + 1);
      long replayed =
          wal.replay(
              r -> {
                if (r.sequence() > tableMaxSeq) {
                  apply(memTable, r);
                }
              });
      maxSeq = Math.max(maxSeq, replayed);
    }
    return new Result(manifest, wal, cache, memTable, tables, maxSeq + 1);
  }

  // Deletes temp files and SSTables the manifest does not list.
  private static void deleteOrphans(Path sstDir, Set<String> live) {
    try (Stream<Path> files = Files.list(sstDir)) {
      for (Path p : files.toList()) {
        String name = p.getFileName().toString();
        boolean orphanTable = name.endsWith(".sst") && !live.contains(name);
        if (orphanTable || name.endsWith(".tmp")) {
          LOG.info("deleting leftover file {}", p);
          Files.delete(p);
        }
      }
    } catch (IOException e) {
      throw new UncheckedIOException("cannot clean " + sstDir, e);
    }
  }

  // Applies one WAL record to a memtable.
  static void apply(MemTable memTable, WalRecord r) {
    switch (r.type()) {
      case PUT -> memTable.put(r.sequence(), r.key(), r.value());
      case DELETE -> memTable.delete(r.sequence(), r.key());
    }
  }
}

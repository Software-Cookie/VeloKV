package io.velokv.server.statemachine;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.zip.CRC32C;

// The byte format of a KV state-machine snapshot: the session table followed by every live SSTable
// file, each with its length and CRC32C.
//
//   [magic "VKSS"][version][sessionBytes length][sessionBytes][file count]
//   per file: [name][length][crc32c][bytes]
//
// SSTables are immutable, so a pinned set of them is already a consistent checkpoint; the archive
// just concatenates them so Raft can store and ship the snapshot as one opaque stream.
final class SnapshotArchive {

  static final int MAGIC = 0x564B5353;
  static final int VERSION = 1;

  private SnapshotArchive() {}

  // Writes the session bytes and the given SSTable files to the stream.
  static void write(OutputStream os, byte[] sessions, List<Path> files) throws IOException {
    DataOutputStream out = new DataOutputStream(os);
    out.writeInt(MAGIC);
    out.writeInt(VERSION);
    out.writeInt(sessions.length);
    out.write(sessions);
    out.writeInt(files.size());
    byte[] buf = new byte[1 << 16];
    for (Path f : files) {
      out.writeUTF(f.getFileName().toString());
      out.writeLong(Files.size(f));
      out.writeInt(crc(f));
      try (InputStream in = Files.newInputStream(f)) {
        for (int n; (n = in.read(buf)) > 0; ) {
          out.write(buf, 0, n);
        }
      }
    }
    out.flush();
  }

  // The parts of a read archive: session bytes and the extracted SSTable files.
  record Contents(byte[] sessions, List<Path> files) {}

  // Reads an archive, writing each SSTable into dir after verifying its checksum.
  static Contents read(InputStream is, Path dir) throws IOException {
    DataInputStream in = new DataInputStream(is);
    if (in.readInt() != MAGIC || in.readInt() != VERSION) {
      throw new IOException("not a VeloKV state-machine snapshot");
    }
    byte[] sessions = new byte[in.readInt()];
    in.readFully(sessions);
    int count = in.readInt();
    Files.createDirectories(dir);
    List<Path> files = new ArrayList<>(count);
    byte[] buf = new byte[1 << 16];
    for (int i = 0; i < count; i++) {
      String name = in.readUTF();
      if (name.contains("/") || name.contains("\\") || !name.endsWith(".sst")) {
        throw new IOException("unexpected file name in snapshot: " + name);
      }
      long length = in.readLong();
      int expected = in.readInt();
      Path target = dir.resolve(name);
      CRC32C crc = new CRC32C();
      try (OutputStream out = Files.newOutputStream(target)) {
        long left = length;
        while (left > 0) {
          int n = in.read(buf, 0, (int) Math.min(buf.length, left));
          if (n < 0) {
            throw new IOException("snapshot truncated inside " + name);
          }
          crc.update(buf, 0, n);
          out.write(buf, 0, n);
          left -= n;
        }
      }
      if ((int) crc.getValue() != expected) {
        throw new IOException("checksum mismatch for " + name + " in snapshot");
      }
      files.add(target);
    }
    return new Contents(sessions, files);
  }

  // Returns the CRC32C of a file.
  private static int crc(Path f) throws IOException {
    CRC32C crc = new CRC32C();
    byte[] buf = new byte[1 << 16];
    try (InputStream in = Files.newInputStream(f)) {
      for (int n; (n = in.read(buf)) > 0; ) {
        crc.update(buf, 0, n);
      }
    }
    return (int) crc.getValue();
  }
}

package io.velokv.storage.wal;

import io.velokv.storage.common.Checksums;
import io.velokv.storage.common.CorruptionException;
import java.nio.ByteBuffer;

// One logged mutation. On-disk layout (big endian):
//   [payloadLength:int][crc32c(payload):int][payload]
//   payload = [type:byte][sequence:long][keyLength:int][key][valueLength:int][value]
// The checksum lets replay detect torn writes and bit rot.
public record WalRecord(long sequence, RecordType type, byte[] key, byte[] value) {

  // Size of the length and checksum fields that precede the payload.
  public static final int HEADER_BYTES = 8;

  // Fixed part of the payload: type, sequence, key length and value length.
  private static final int PAYLOAD_FIXED_BYTES = 1 + 8 + 4 + 4;

  // Returns the number of bytes this record will occupy on disk.
  public int encodedSize() {
    return HEADER_BYTES + PAYLOAD_FIXED_BYTES + key.length + value.length;
  }

  // Serializes this record into the on-disk layout including length and checksum.
  public ByteBuffer encode() {
    int payloadLength = PAYLOAD_FIXED_BYTES + key.length + value.length;
    byte[] out = new byte[HEADER_BYTES + payloadLength];
    ByteBuffer buf = ByteBuffer.wrap(out);
    buf.putInt(payloadLength).putInt(0);
    buf.put(type.code()).putLong(sequence);
    buf.putInt(key.length).put(key);
    buf.putInt(value.length).put(value);
    int crc = Checksums.crc32c(out, HEADER_BYTES, payloadLength);
    buf.putInt(4, crc);
    buf.flip();
    return buf;
  }

  // Decodes a payload whose checksum has already been verified by the caller.
  static WalRecord decodePayload(byte[] payload) {
    ByteBuffer buf = ByteBuffer.wrap(payload);
    RecordType type = RecordType.fromCode(buf.get());
    long sequence = buf.getLong();
    byte[] key = readBytes(buf);
    byte[] value = readBytes(buf);
    if (buf.hasRemaining()) {
      throw new CorruptionException("trailing bytes in WAL record " + sequence);
    }
    return new WalRecord(sequence, type, key, value);
  }

  // Reads a length-prefixed byte array and rejects lengths that overrun the buffer.
  private static byte[] readBytes(ByteBuffer buf) {
    int length = buf.getInt();
    if (length < 0 || length > buf.remaining()) {
      throw new CorruptionException("bad field length " + length + " in WAL record");
    }
    byte[] bytes = new byte[length];
    buf.get(bytes);
    return bytes;
  }
}

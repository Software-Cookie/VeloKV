package io.velokv.storage.common;

// A key paired with its entry, produced by iterators over memtables and SSTables.
public record KeyEntry(byte[] key, Entry entry) {}

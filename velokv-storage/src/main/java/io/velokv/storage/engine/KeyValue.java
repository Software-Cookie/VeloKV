package io.velokv.storage.engine;

// One live key and its value, returned by SCAN.
public record KeyValue(byte[] key, byte[] value) {}

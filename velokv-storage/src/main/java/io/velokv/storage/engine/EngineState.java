package io.velokv.storage.engine;

import io.velokv.storage.memtable.MemTable;

// One consistent view of every layer readers search: the active memtable, the memtable being
// flushed (or null) and the current Version of SSTables. Writers replace the whole record
// atomically, so a reader that grabbed it always sees a matching set of layers.
record EngineState(MemTable active, MemTable immutable, Version version) {}

# Benchmarks

All numbers in this file were measured on the development laptop described below. Commands to reproduce each one are given with the result.

## Key distribution across shards

`./gradlew :velokv-proto:test --tests "*ConsistentHashRingTest*"` writes `velokv-proto/build/ring-distribution.txt`:

```
1,000,000 keys, 4 shards, 128 virtual nodes per shard
  shard 0 | #############################################      233,911
  shard 1 | #################################################  253,862
  shard 2 | #################################################  255,489
  shard 3 | ################################################## 256,738
  std dev = 3.74% of mean

1,000,000 keys, 4 shards, 1 virtual node per shard
  shard 0 | ################################################## 691,999
  shard 1 | #####                                              69,272
  shard 2 | #                                                  14,384
  shard 3 | ################                                   224,345
  std dev = 106.62% of mean
```

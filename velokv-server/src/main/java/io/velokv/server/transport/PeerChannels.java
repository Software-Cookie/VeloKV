package io.velokv.server.transport;

import io.grpc.ManagedChannel;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

// One long-lived gRPC channel per peer node, shared by every Raft group on this node. gRPC
// multiplexes all calls over the channel's HTTP/2 connection and reconnects on its own.
public final class PeerChannels implements AutoCloseable {

  private final Map<String, String> addresses;
  private final Map<String, ManagedChannel> channels = new ConcurrentHashMap<>();
  private final Map<String, Long> lastBackoffReset = new ConcurrentHashMap<>();

  // Creates channels lazily for the given peer id -> host:port map.
  public PeerChannels(Map<String, String> addresses) {
    this.addresses = Map.copyOf(addresses);
  }

  // Returns the channel to a peer, creating it on first use.
  public ManagedChannel channel(String peerId) {
    String address = addresses.get(peerId);
    if (address == null) {
      throw new IllegalArgumentException("unknown peer " + peerId);
    }
    return channels.computeIfAbsent(
        peerId,
        id ->
            NettyChannelBuilder.forTarget(address)
                .usePlaintext()
                .maxInboundMessageSize(16 * 1024 * 1024)
                .keepAliveTime(30, TimeUnit.SECONDS)
                .build());
  }

  // Called when an RPC to a peer failed. gRPC backs off reconnecting exponentially (up to two
  // minutes), which would keep a restarted peer cut off; resetting the backoff at most once per
  // second lets the channel reconnect as soon as the peer is back.
  public void onFailure(String peerId) {
    ManagedChannel ch = channels.get(peerId);
    if (ch == null) {
      return;
    }
    long now = System.nanoTime() / 1_000_000;
    Long last = lastBackoffReset.get(peerId);
    if (last == null || now - last >= 1000) {
      lastBackoffReset.put(peerId, now);
      ch.resetConnectBackoff();
    }
  }

  // Throws away the channel to a peer that turned out to reach the wrong node; the next call
  // creates a new channel, which resolves the host name again.
  public void reset(String peerId) {
    ManagedChannel old = channels.remove(peerId);
    if (old != null) {
      old.shutdownNow();
    }
  }

  // Returns the address of a peer, or null if unknown.
  public String address(String peerId) {
    return addresses.get(peerId);
  }

  // Closes every channel.
  @Override
  public void close() {
    for (ManagedChannel ch : channels.values()) {
      ch.shutdownNow();
    }
    for (ManagedChannel ch : channels.values()) {
      try {
        ch.awaitTermination(2, TimeUnit.SECONDS);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        return;
      }
    }
  }
}

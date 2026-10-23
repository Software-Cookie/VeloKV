package io.velokv.cli.commands;

import io.velokv.cli.VeloKvCli;
import io.velokv.client.VeloKvClient;
import io.velokv.proto.ClusterStatusResponse;
import io.velokv.proto.ShardStatus;
import java.io.PrintWriter;
import picocli.CommandLine.Command;
import picocli.CommandLine.ParentCommand;

// velokv cluster status
@Command(name = "status", description = "Show leader, term and log positions of every shard.")
public final class ClusterStatusCommand extends ClientCommand {

  private static final String ROW = "%-6s %-10s %-6s %-8s %-10s %-10s %-8s%n";

  @ParentCommand ClusterCommand parent;

  // Returns the top-level command.
  @Override
  VeloKvCli root() {
    return parent.root();
  }

  // Prints a table with one row per shard hosted by the node.
  @Override
  int run(VeloKvClient client, PrintWriter out) {
    ClusterStatusResponse s = client.status();
    out.printf(
        "node %s (%s), up %d s%n", s.getNodeId(), s.getAddress(), s.getUptimeMillis() / 1000);
    out.printf(ROW, "shard", "role", "term", "leader", "commit", "applied", "sstables");
    for (ShardStatus sh : s.getShardsList()) {
      out.printf(
          ROW,
          sh.getShardId(),
          sh.getRole(),
          sh.getTerm(),
          sh.getLeaderId().isEmpty() ? "-" : sh.getLeaderId(),
          sh.getCommitIndex(),
          sh.getLastApplied(),
          sh.getSstableCount());
    }
    return 0;
  }
}

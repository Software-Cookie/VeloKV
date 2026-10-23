package io.velokv.cli.commands;

import io.velokv.cli.VeloKvCli;
import picocli.CommandLine.Command;
import picocli.CommandLine.ParentCommand;

// velokv cluster <subcommand>
@Command(
    name = "cluster",
    description = "Cluster administration commands.",
    subcommands = {ClusterStatusCommand.class})
public final class ClusterCommand {

  @ParentCommand VeloKvCli parent;

  // Returns the top-level command that holds the global options.
  VeloKvCli root() {
    return parent;
  }
}

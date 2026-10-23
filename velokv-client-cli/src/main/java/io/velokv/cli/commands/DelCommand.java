package io.velokv.cli.commands;

import io.velokv.cli.VeloKvCli;
import io.velokv.client.VeloKvClient;
import java.io.PrintWriter;
import picocli.CommandLine.Command;
import picocli.CommandLine.Parameters;
import picocli.CommandLine.ParentCommand;

// velokv del <key>
@Command(name = "del", description = "Delete a key.")
public final class DelCommand extends ClientCommand {

  @ParentCommand VeloKvCli parent;

  @Parameters(index = "0", description = "Key (UTF-8 text).")
  String key;

  // Returns the top-level command.
  @Override
  VeloKvCli root() {
    return parent;
  }

  // Deletes the key and prints OK.
  @Override
  int run(VeloKvClient client, PrintWriter out) {
    client.delete(bytes(key));
    out.println("OK");
    return 0;
  }
}

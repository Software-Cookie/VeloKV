package io.velokv.cli.commands;

import io.velokv.cli.VeloKvCli;
import io.velokv.client.VeloKvClient;
import java.io.PrintWriter;
import picocli.CommandLine.Command;
import picocli.CommandLine.Parameters;
import picocli.CommandLine.ParentCommand;

// velokv put <key> <value>
@Command(name = "put", description = "Store a value under a key.")
public final class PutCommand extends ClientCommand {

  @ParentCommand VeloKvCli parent;

  @Parameters(index = "0", description = "Key (UTF-8 text).")
  String key;

  @Parameters(index = "1", description = "Value (UTF-8 text).")
  String value;

  // Returns the top-level command.
  @Override
  VeloKvCli root() {
    return parent;
  }

  // Stores the value and prints OK.
  @Override
  int run(VeloKvClient client, PrintWriter out) {
    client.put(bytes(key), bytes(value));
    out.println("OK");
    return 0;
  }
}

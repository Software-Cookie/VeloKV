package io.velokv.cli.commands;

import io.velokv.cli.VeloKvCli;
import io.velokv.client.VeloKvClient;
import java.io.PrintWriter;
import java.util.Optional;
import picocli.CommandLine.Command;
import picocli.CommandLine.Parameters;
import picocli.CommandLine.ParentCommand;

// velokv get <key>
@Command(name = "get", description = "Read the value of a key.")
public final class GetCommand extends ClientCommand {

  @ParentCommand VeloKvCli parent;

  @Parameters(index = "0", description = "Key (UTF-8 text).")
  String key;

  // Returns the top-level command.
  @Override
  VeloKvCli root() {
    return parent;
  }

  // Prints the value, or (nil) when the key does not exist.
  @Override
  int run(VeloKvClient client, PrintWriter out) {
    Optional<byte[]> v = client.get(bytes(key));
    out.println(v.map(ClientCommand::text).orElse("(nil)"));
    return 0;
  }
}

package io.velokv.cli.commands;

import io.velokv.cli.VeloKvCli;
import io.velokv.client.VeloKvClient;
import java.io.PrintWriter;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;
import picocli.CommandLine.Parameters;
import picocli.CommandLine.ParentCommand;

// velokv cas <key> <expected> <new>   (use --absent to require a missing key)
@Command(
    name = "cas",
    description = "Compare-and-set: write the new value only if the current value is expected.")
public final class CasCommand extends ClientCommand {

  @ParentCommand VeloKvCli parent;

  @Parameters(index = "0", description = "Key (UTF-8 text).")
  String key;

  @Parameters(index = "1", description = "Expected current value (ignored with --absent).")
  String expected;

  @Parameters(index = "2", arity = "0..1", description = "New value; omit with --delete.")
  String newValue;

  @Option(names = "--absent", description = "Succeed only if the key does not exist.")
  boolean absent;

  @Option(names = "--delete", description = "Delete the key instead of writing a new value.")
  boolean delete;

  // Returns the top-level command.
  @Override
  VeloKvCli root() {
    return parent;
  }

  // Runs compare-and-set and prints whether it applied; exit code 2 when it did not.
  @Override
  int run(VeloKvClient client, PrintWriter out) {
    if (!delete && newValue == null) {
      throw new IllegalArgumentException("give a new value or --delete");
    }
    boolean ok =
        client.cas(bytes(key), absent ? null : bytes(expected), delete ? null : bytes(newValue));
    out.println(ok ? "OK" : "FAILED (current value did not match)");
    return ok ? 0 : 2;
  }
}

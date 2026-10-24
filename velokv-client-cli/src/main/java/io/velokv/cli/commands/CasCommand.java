package io.velokv.cli.commands;

import io.velokv.cli.VeloKvCli;
import io.velokv.client.VeloKvClient;
import java.io.PrintWriter;
import java.util.List;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;
import picocli.CommandLine.Parameters;
import picocli.CommandLine.ParentCommand;

// velokv cas <key> <expected> <new>        write <new> if the current value is <expected>
// velokv cas <key> --absent <new>          write <new> if the key does not exist
// velokv cas <key> <expected> --delete     delete the key if the current value is <expected>
@Command(
    name = "cas",
    description = "Compare-and-set: change a key only if its current value is the expected one.")
public final class CasCommand extends ClientCommand {

  @ParentCommand VeloKvCli parent;

  @Parameters(index = "0", description = "Key (UTF-8 text).")
  String key;

  @Parameters(
      index = "1..*",
      arity = "0..2",
      description = "<expected> <new>, or just <new> with --absent, or <expected> with --delete.")
  List<String> values = List.of();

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
    int needed = (absent ? 0 : 1) + (delete ? 0 : 1);
    if (values.size() != needed) {
      throw new IllegalArgumentException(
          "expected "
              + needed
              + " value(s): use <expected> <new>, --absent <new>, or <expected> --delete");
    }
    byte[] expected = absent ? null : bytes(values.get(0));
    byte[] newValue = delete ? null : bytes(values.get(values.size() - 1));
    boolean ok = client.cas(bytes(key), expected, newValue);
    out.println(ok ? "OK" : "FAILED (current value did not match)");
    return ok ? 0 : 2;
  }
}

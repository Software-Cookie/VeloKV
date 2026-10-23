package io.velokv.cli.commands;

import io.velokv.cli.VeloKvCli;
import io.velokv.client.VeloKvClient;
import io.velokv.proto.KeyValue;
import java.io.PrintWriter;
import java.util.List;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;
import picocli.CommandLine.Parameters;
import picocli.CommandLine.ParentCommand;

// velokv scan <start> [end] --limit N
@Command(name = "scan", description = "List keys with start <= key < end in key order.")
public final class ScanCommand extends ClientCommand {

  @ParentCommand VeloKvCli parent;

  @Parameters(index = "0", description = "First key (inclusive).")
  String start;

  @Parameters(index = "1", arity = "0..1", description = "End key (exclusive); omit for no limit.")
  String end = "";

  @Option(
      names = "--limit",
      defaultValue = "10",
      description = "Maximum entries (default: ${DEFAULT-VALUE}).")
  int limit;

  // Returns the top-level command.
  @Override
  VeloKvCli root() {
    return parent;
  }

  // Prints one "key = value" line per entry and a count.
  @Override
  int run(VeloKvClient client, PrintWriter out) {
    List<KeyValue> entries = client.scan(bytes(start), bytes(end), limit);
    for (KeyValue kv : entries) {
      out.println(kv.getKey().toStringUtf8() + " = " + kv.getValue().toStringUtf8());
    }
    out.println("(" + entries.size() + " entries)");
    return 0;
  }
}

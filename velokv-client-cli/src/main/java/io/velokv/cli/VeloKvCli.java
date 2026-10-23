package io.velokv.cli;

import io.velokv.cli.commands.CasCommand;
import io.velokv.cli.commands.ClusterCommand;
import io.velokv.cli.commands.DelCommand;
import io.velokv.cli.commands.GetCommand;
import io.velokv.cli.commands.PutCommand;
import io.velokv.cli.commands.ScanCommand;
import io.velokv.client.VeloKvClient;
import java.io.PrintWriter;
import java.time.Duration;
import picocli.CommandLine;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;

// The `velokv` command-line tool. Global options select the server and timeout; each operation
// is a subcommand: put, get, del, scan, cas, cluster status.
@Command(
    name = "velokv",
    mixinStandardHelpOptions = true,
    version = "velokv 1.0.0",
    description = "Command-line client for the VeloKV distributed key-value store.",
    subcommands = {
      PutCommand.class,
      GetCommand.class,
      DelCommand.class,
      ScanCommand.class,
      CasCommand.class,
      ClusterCommand.class
    })
public final class VeloKvCli implements Runnable {

  @Option(
      names = {"-s", "--server"},
      description = "Server address(es), comma separated (default: ${DEFAULT-VALUE}).",
      defaultValue = "localhost:9091")
  String servers;

  @Option(
      names = {"-t", "--timeout"},
      description = "Per-request timeout in milliseconds (default: ${DEFAULT-VALUE}).",
      defaultValue = "5000")
  long timeoutMillis;

  @CommandLine.Spec CommandLine.Model.CommandSpec spec;

  // Parses arguments with picocli and exits with the command's exit code.
  public static void main(String[] args) {
    System.exit(
        execute(args, new PrintWriter(System.out, true), new PrintWriter(System.err, true)));
  }

  // Runs the CLI with the given output streams and returns the exit code (used by tests).
  public static int execute(String[] args, PrintWriter out, PrintWriter err) {
    CommandLine cmd = new CommandLine(new VeloKvCli());
    cmd.setOut(out);
    cmd.setErr(err);
    return cmd.execute(args);
  }

  // Without a subcommand, prints usage.
  @Override
  public void run() {
    spec.commandLine().usage(spec.commandLine().getOut());
  }

  // Opens a client using the global options.
  public VeloKvClient openClient() {
    return VeloKvClient.connect(servers.split(",")[0].trim(), Duration.ofMillis(timeoutMillis));
  }
}

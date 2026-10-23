package io.velokv.cli.commands;

import io.grpc.StatusRuntimeException;
import io.velokv.cli.VeloKvCli;
import io.velokv.client.VeloKvClient;
import java.io.PrintWriter;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.Callable;
import picocli.CommandLine;

// Shared plumbing for subcommands: opens a client from the global options, runs the command, and
// turns gRPC errors into a readable message and exit code 1.
abstract class ClientCommand implements Callable<Integer> {

  @CommandLine.Spec CommandLine.Model.CommandSpec spec;

  // Returns the top-level command that holds the global options.
  abstract VeloKvCli root();

  // Runs the command with an open client and returns the exit code.
  abstract int run(VeloKvClient client, PrintWriter out);

  // Opens the client, runs the command, and reports errors.
  @Override
  public Integer call() {
    PrintWriter out = spec.commandLine().getOut();
    PrintWriter err = spec.commandLine().getErr();
    try (VeloKvClient client = root().openClient()) {
      return run(client, out);
    } catch (StatusRuntimeException e) {
      err.println("error: " + VeloKvClient.describe(e));
      return 1;
    } catch (RuntimeException e) {
      err.println("error: " + e.getMessage());
      return 1;
    }
  }

  // Encodes command-line text as UTF-8 bytes.
  static byte[] bytes(String s) {
    return s.getBytes(StandardCharsets.UTF_8);
  }

  // Decodes stored bytes as UTF-8 text for printing.
  static String text(byte[] b) {
    return new String(b, StandardCharsets.UTF_8);
  }
}

package com.pipelinemd.doctor.cli;

import picocli.CommandLine;
import picocli.CommandLine.Command;

/** Entry point: {@code doctor <subcommand>}. */
@Command(name = "doctor", mixinStandardHelpOptions = true, version = "doctor 0.1.0",
        description = "Read-only diagnostics for the event pipeline.",
        subcommands = {CollectCommand.class, IndexCommand.class, SearchCommand.class, DiagnoseCommand.class})
public final class Main implements Runnable {
    static {
        if (System.getProperty("org.slf4j.simpleLogger.defaultLogLevel") == null) {
            System.setProperty("org.slf4j.simpleLogger.defaultLogLevel", "warn");
        }
    }

    @Override
    public void run() {
        CommandLine.usage(this, System.err);
    }

    public static void main(String[] args) {
        System.exit(commandLine().execute(args));
    }

    /** Errors print as one line ("doctor: ..."), with the stack trace only when DOCTOR_DEBUG is set. */
    static CommandLine commandLine() {
        CommandLine cl = new CommandLine(new Main());
        cl.setExecutionExceptionHandler((ex, cmd, parsed) -> {
            if (System.getenv("DOCTOR_DEBUG") != null) {
                ex.printStackTrace(cmd.getErr());
            } else {
                String msg = ex.getMessage() == null ? ex.getClass().getSimpleName() : ex.getMessage();
                cmd.getErr().println("doctor " + cmd.getCommandName() + ": " + msg);
            }
            return 1;
        });
        return cl;
    }
}

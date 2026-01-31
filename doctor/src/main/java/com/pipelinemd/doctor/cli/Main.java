package com.pipelinemd.doctor.cli;

import picocli.CommandLine;
import picocli.CommandLine.Command;

/** Entry point: {@code doctor <subcommand>}. */
@Command(name = "doctor", mixinStandardHelpOptions = true, version = "doctor 0.1.0",
        description = "Read-only diagnostics for the event pipeline.",
        subcommands = {CollectCommand.class})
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
        System.exit(new CommandLine(new Main()).execute(args));
    }
}

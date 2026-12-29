package com.voxphone.relay;

/**
 * Standalone entrypoint for voxphone-relay.jar (Java 21).
 */
public final class RelayServerMain {
    private RelayServerMain() {
    }

    public static void main(String[] args) {
        RelayConfig config = RelayConfig.parseArgs(args);
        if (config.showHelp()) {
            printUsage();
            return;
        }

        VoxPhoneRelayServer server = new VoxPhoneRelayServer(config);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("[VoxPhone Relay] Shutting down and saving state...");
            server.shutdownCleanly();
        }, "voxphone-relay-shutdown"));

        server.start();
    }

    private static void printUsage() {
        System.out.println("VoxPhone Standalone Relay Server (Render.com / Playit.gg / Local)");
        System.out.println("Usage: java -jar voxphone-relay.jar [options]");
        System.out.println("  --port <port>          Bind port on 0.0.0.0 (env: PORT, default: 8765)");
        System.out.println("  --passcode <secret>    Optional shared passcode (env: RELAY_PASSCODE)");
        System.out.println("  --database-url <url>   Optional PostgreSQL URL (env: DATABASE_URL)");
        System.out.println("  --data-dir <path>      Fallback dir for relay_state.json (default: ./voxphone-relay-data)");
        System.out.println("  --max-frame-kb <kb>    Max FaceTime frame size in KB (env: MAX_FRAME_KB, default: 128)");
        System.out.println("  --max-photo-kb <kb>    Max gallery photo size in KB (env: MAX_PHOTO_KB, default: 512)");
        System.out.println("  --help                 Show this help message");
    }
}

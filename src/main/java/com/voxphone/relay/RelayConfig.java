package com.voxphone.relay;

import java.nio.file.Path;
import java.util.Map;

/**
 * Configuration for the standalone VoxPhone Relay Server (Render.com Docker + Playit.gg + Local):
 * Environment variables (with CLI overrides):
 * - PORT           (default: 8765) — always binds to 0.0.0.0
 * - RELAY_PASSCODE (optional, fallback VOXPHONE_PASSCODE)
 * - DATABASE_URL   (optional PostgreSQL connection string; falls back to relay_state.json)
 * - MAX_FRAME_KB   (default: 128)
 * - MAX_PHOTO_KB   (default: 512)
 */
public record RelayConfig(
    int port,
    String passcode,
    Path dataDir,
    boolean showHelp,
    int maxFrameKb,
    int maxPhotoKb,
    String databaseUrl
) {
    public static final int DEFAULT_PORT = 8765;
    public static final int DEFAULT_MAX_FRAME_KB = 128;
    public static final int DEFAULT_MAX_PHOTO_KB = 512;

    public RelayConfig(int port, String passcode, Path dataDir, boolean showHelp) {
        this(port, passcode, dataDir, showHelp, DEFAULT_MAX_FRAME_KB, DEFAULT_MAX_PHOTO_KB, "");
    }

    public RelayConfig(int port, String passcode, Path dataDir, boolean showHelp, int maxFrameKb, int maxPhotoKb) {
        this(port, passcode, dataDir, showHelp, maxFrameKb, maxPhotoKb, "");
    }

    public RelayConfig {
        passcode = passcode == null ? "" : passcode.trim();
        maxFrameKb = Math.clamp(maxFrameKb, 16, 1024);
        maxPhotoKb = Math.clamp(maxPhotoKb, 64, 4096);
        databaseUrl = databaseUrl == null ? "" : databaseUrl.trim();
    }

    public static RelayConfig parseArgs(String[] args) {
        return parseArgs(args, System.getenv());
    }

    public static RelayConfig parseArgs(String[] args, Map<String, String> env) {
        int port = parseIntOrDefault(envGet(env, "PORT"), DEFAULT_PORT, 0, 65535);
        String passcode = envGet(env, "RELAY_PASSCODE");
        if (passcode.isEmpty()) {
            passcode = envGet(env, "VOXPHONE_PASSCODE");
        }
        String databaseUrl = envGet(env, "DATABASE_URL");
        int maxFrameKb = parseIntOrDefault(envGet(env, "MAX_FRAME_KB"), DEFAULT_MAX_FRAME_KB, 16, 1024);
        int maxPhotoKb = parseIntOrDefault(envGet(env, "MAX_PHOTO_KB"), DEFAULT_MAX_PHOTO_KB, 64, 4096);
        Path dataDir = Path.of("voxphone-relay-data").toAbsolutePath().normalize();
        boolean showHelp = false;

        if (args != null) {
            for (int i = 0; i < args.length; i++) {
                String a = args[i];
                if ("--help".equalsIgnoreCase(a) || "-h".equalsIgnoreCase(a)) {
                    showHelp = true;
                } else if ("--port".equalsIgnoreCase(a) && i + 1 < args.length) {
                    port = parseIntOrDefault(args[++i], port, 0, 65535);
                } else if ("--passcode".equalsIgnoreCase(a) && i + 1 < args.length) {
                    passcode = args[++i].trim();
                } else if ("--data-dir".equalsIgnoreCase(a) && i + 1 < args.length) {
                    dataDir = Path.of(args[++i].trim()).toAbsolutePath().normalize();
                } else if ("--max-frame-kb".equalsIgnoreCase(a) && i + 1 < args.length) {
                    maxFrameKb = parseIntOrDefault(args[++i], maxFrameKb, 16, 1024);
                } else if ("--max-photo-kb".equalsIgnoreCase(a) && i + 1 < args.length) {
                    maxPhotoKb = parseIntOrDefault(args[++i], maxPhotoKb, 64, 4096);
                } else if ("--database-url".equalsIgnoreCase(a) && i + 1 < args.length) {
                    databaseUrl = args[++i].trim();
                }
            }
        }
        return new RelayConfig(port, passcode, dataDir, showHelp, maxFrameKb, maxPhotoKb, databaseUrl);
    }

    private static String envGet(Map<String, String> env, String key) {
        if (env == null) return "";
        String v = env.get(key);
        return v == null ? "" : v.trim();
    }

    private static int parseIntOrDefault(String raw, int fallback, int min, int max) {
        if (raw == null || raw.isBlank()) return fallback;
        try {
            int v = Integer.parseInt(raw.trim());
            return (v >= min && v <= max) ? v : fallback;
        } catch (NumberFormatException ex) {
            return fallback;
        }
    }

    public boolean requiresPasscode() {
        return passcode != null && !passcode.isBlank();
    }

    public boolean hasDatabaseUrl() {
        return databaseUrl != null && !databaseUrl.isBlank();
    }

    public int maxFrameBase64Chars() {
        return ((maxFrameKb * 1024) * 4) / 3 + 64;
    }

    public int maxPhotoBase64Chars() {
        return ((maxPhotoKb * 1024) * 4) / 3 + 64;
    }
}

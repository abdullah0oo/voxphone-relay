package com.voxphone.relay;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;

import java.io.IOException;
import java.net.URI;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.sql.*;
import java.util.*;

/**
 * Dual-mode persistence repository for VoxPhone Relay Server:
 * - If DATABASE_URL (PostgreSQL) is configured (e.g. Render.com managed Postgres), stores and loads
 *   the relay JSON state inside table `voxphone_relay_state` so data survives ephemeral container restarts.
 * - Otherwise falls back cleanly to atomic local JSON persistence (`relay_state.json`).
 */
public final class RelayPersistence {
    private static final Gson GSON = new GsonBuilder().setPrettyPrinting().create();
    private static final String STATE_ROW_ID = "main";

    public record JdbcTarget(String jdbcUrl, String username, String password) {}

    public static final class AccountRecord {
        public String uuid;
        public String username;
        public String authToken;
        public long lastSeenMs;
    }

    public static final class StoredMessage {
        public String messageId;
        public String conversationId;
        public String senderUuid;
        public String senderName;
        public long timestampMs;
        public String text;
        public String photoName;
        public String photoB64;
    }

    public static final class StoredConversation {
        public String conversationId;
        public String title;
        public boolean group;
        public List<String> memberUuids = new ArrayList<>();
        public List<StoredMessage> messages = new ArrayList<>();
        public long updatedAtMs;
    }

    public static final class StoredCallRecord {
        public String peerUuid;
        public String peerName;
        public boolean videoCall;
        public boolean outgoing;
        public boolean missed;
        public long startedAtMs;
        public int durationSeconds;
    }

    public static final class RelayStateData {
        public Map<String, AccountRecord> accounts = new LinkedHashMap<>();
        public Map<String, Set<String>> friends = new LinkedHashMap<>();
        public Map<String, Map<String, Long>> incomingRequests = new LinkedHashMap<>();
        public Map<String, Set<String>> blocked = new LinkedHashMap<>();
        public Map<String, StoredConversation> conversations = new LinkedHashMap<>();
        public Map<String, List<StoredCallRecord>> callRecents = new LinkedHashMap<>();
    }

    private final Path dataDir;
    private final Path stateFile;
    private final JdbcTarget pgTarget;
    private boolean postgresActive;
    private RelayStateData state;

    public RelayPersistence(Path dataDir) {
        this(dataDir, "");
    }

    public RelayPersistence(Path dataDir, String databaseUrl) {
        this.dataDir = dataDir.toAbsolutePath().normalize();
        this.stateFile = this.dataDir.resolve("relay_state.json");
        this.pgTarget = parsePostgresUrl(databaseUrl);
        this.postgresActive = this.pgTarget != null && initPostgresTable();
        this.state = load();
    }

    public boolean isUsingPostgres() {
        return postgresActive;
    }

    public String storageDescription() {
        return postgresActive ? "PostgreSQL (DATABASE_URL)" : ("Local JSON (" + stateFile + ")");
    }

    public synchronized RelayStateData data() {
        return state;
    }

    /**
     * Parses Render.com / Heroku / standard PostgreSQL URLs into a JDBC connection target:
     * supports `postgres://user:pass@host[:port]/db[?params]`, `postgresql://...`, and `jdbc:postgresql://...`.
     */
    public static JdbcTarget parsePostgresUrl(String rawUrl) {
        if (rawUrl == null || rawUrl.isBlank()) {
            return null;
        }
        String trimmed = rawUrl.trim();
        if (trimmed.startsWith("jdbc:postgresql://")) {
            return new JdbcTarget(trimmed, null, null);
        }
        if (trimmed.startsWith("postgres://") || trimmed.startsWith("postgresql://")) {
            try {
                String normalized = trimmed.startsWith("postgres://")
                    ? "postgresql://" + trimmed.substring("postgres://".length())
                    : trimmed;
                URI uri = URI.create(normalized);
                String host = uri.getHost();
                if (host == null || host.isBlank()) return null;
                int port = uri.getPort() > 0 ? uri.getPort() : 5432;
                String path = uri.getPath() == null ? "" : uri.getPath();
                String query = uri.getRawQuery();
                String jdbc = "jdbc:postgresql://" + host + ":" + port + path
                    + (query != null && !query.isBlank() ? "?" + query : "");

                String user = null;
                String pass = null;
                String userInfo = uri.getRawUserInfo();
                if (userInfo != null && !userInfo.isBlank()) {
                    int colon = userInfo.indexOf(':');
                    if (colon >= 0) {
                        user = URLDecoder.decode(userInfo.substring(0, colon), StandardCharsets.UTF_8);
                        pass = URLDecoder.decode(userInfo.substring(colon + 1), StandardCharsets.UTF_8);
                    } else {
                        user = URLDecoder.decode(userInfo, StandardCharsets.UTF_8);
                    }
                }
                return new JdbcTarget(jdbc, user, pass);
            } catch (Exception ex) {
                System.err.println("[VoxPhone Relay] Invalid DATABASE_URL format: " + ex.getMessage());
                return null;
            }
        }
        return null;
    }

    private Connection openPgConnection() throws SQLException {
        if (pgTarget.username() != null) {
            return DriverManager.getConnection(pgTarget.jdbcUrl(), pgTarget.username(), pgTarget.password());
        }
        return DriverManager.getConnection(pgTarget.jdbcUrl());
    }

    private boolean initPostgresTable() {
        try (Connection conn = openPgConnection();
             Statement stmt = conn.createStatement()) {
            stmt.executeUpdate(
                "CREATE TABLE IF NOT EXISTS voxphone_relay_state (" +
                "id TEXT PRIMARY KEY, " +
                "payload TEXT NOT NULL, " +
                "updated_at BIGINT NOT NULL" +
                ")"
            );
            return true;
        } catch (Exception ex) {
            System.err.println("[VoxPhone Relay] PostgreSQL unavailable, falling back to local relay_state.json: " + ex.getMessage());
            return false;
        }
    }

    private RelayStateData load() {
        if (postgresActive) {
            try (Connection conn = openPgConnection();
                 PreparedStatement ps = conn.prepareStatement("SELECT payload FROM voxphone_relay_state WHERE id = ?")) {
                ps.setString(1, STATE_ROW_ID);
                try (ResultSet rs = ps.executeQuery()) {
                    if (rs.next()) {
                        String json = rs.getString(1);
                        RelayStateData parsed = parseStateJson(json);
                        if (parsed != null) return parsed;
                    }
                }
                return new RelayStateData();
            } catch (Exception ex) {
                System.err.println("[VoxPhone Relay] Failed to load state from PostgreSQL, falling back to file: " + ex.getMessage());
                postgresActive = false;
            }
        }

        try {
            Files.createDirectories(dataDir);
            if (Files.exists(stateFile)) {
                String raw = Files.readString(stateFile, StandardCharsets.UTF_8);
                RelayStateData parsed = parseStateJson(raw);
                if (parsed != null) return parsed;
            }
        } catch (Exception ex) {
            System.err.println("[VoxPhone Relay] Could not load relay_state.json, starting fresh: " + ex.getMessage());
        }
        return new RelayStateData();
    }

    private static RelayStateData parseStateJson(String raw) {
        if (raw == null || raw.isBlank()) return null;
        RelayStateData parsed = GSON.fromJson(raw, RelayStateData.class);
        if (parsed != null) {
            if (parsed.accounts == null) parsed.accounts = new LinkedHashMap<>();
            if (parsed.friends == null) parsed.friends = new LinkedHashMap<>();
            if (parsed.incomingRequests == null) parsed.incomingRequests = new LinkedHashMap<>();
            if (parsed.blocked == null) parsed.blocked = new LinkedHashMap<>();
            if (parsed.conversations == null) parsed.conversations = new LinkedHashMap<>();
            if (parsed.callRecents == null) parsed.callRecents = new LinkedHashMap<>();
        }
        return parsed;
    }

    public synchronized void save() {
        String json = GSON.toJson(state);
        if (postgresActive) {
            try (Connection conn = openPgConnection();
                 PreparedStatement ps = conn.prepareStatement(
                     "INSERT INTO voxphone_relay_state (id, payload, updated_at) VALUES (?, ?, ?) " +
                     "ON CONFLICT (id) DO UPDATE SET payload = EXCLUDED.payload, updated_at = EXCLUDED.updated_at")) {
                ps.setString(1, STATE_ROW_ID);
                ps.setString(2, json);
                ps.setLong(3, System.currentTimeMillis());
                ps.executeUpdate();
                return;
            } catch (Exception ex) {
                System.err.println("[VoxPhone Relay] Failed to persist state to PostgreSQL: " + ex.getMessage());
            }
        }

        try {
            Files.createDirectories(dataDir);
            Path tmp = dataDir.resolve("relay_state.json.tmp");
            Files.writeString(tmp, json, StandardCharsets.UTF_8);
            try {
                Files.move(tmp, stateFile, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
            } catch (IOException atomicFallback) {
                Files.move(tmp, stateFile, StandardCopyOption.REPLACE_EXISTING);
            }
        } catch (IOException ex) {
            System.err.println("[VoxPhone Relay] Failed to persist relay_state.json: " + ex.getMessage());
        }
    }
}

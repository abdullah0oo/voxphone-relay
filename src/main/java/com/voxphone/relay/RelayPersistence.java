package com.voxphone.relay;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;

import java.io.IOException;
import java.net.URI;
import java.net.URLDecoder;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * Dual-mode persistence repository for VoxPhone Relay Server:
 * - If DATABASE_URL (PostgreSQL) is configured (e.g. Neon serverless Postgres or Render Postgres),
 *   stores and loads relay JSON state in `voxphone_relay_state` over a Neon-tuned HikariCP pool
 *   with automatic SSL (`sslmode=require`), PgBouncer compatibility (`prepareThreshold=0`),
 *   scale-to-zero friendly idle closing (`minimumIdle=0`), and automatic retry/reconnect on cold starts.
 * - Otherwise falls back cleanly to atomic local JSON persistence (`relay_state.json`).
 */
public final class RelayPersistence implements AutoCloseable {
    private static final Gson GSON = new GsonBuilder().setPrettyPrinting().create();
    private static final String STATE_ROW_ID = "main";
    private static final int MAX_PG_ATTEMPTS = 3;

    public record JdbcTarget(String jdbcUrl, String username, String password) {}

    public record StoredVoiceNote(String noteId, String payloadB64, int durationMs, long createdAtMs) {}

    @FunctionalInterface
    private interface SqlWork<T> {
        T run(Connection conn) throws SQLException;
    }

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

    public static final class StoredVoxelPost {
        public String postId;
        public String authorUuid;
        public String authorName;
        public String caption;
        public String gifUrl;
        public int gifWidth;
        public int gifHeight;
        public String gifPreviewUrl;
        public long createdAtMs;
        public List<String> likedByUuids = new ArrayList<>();
    }

    public static final class RelayStateData {
        public Map<String, AccountRecord> accounts = new LinkedHashMap<>();
        public Map<String, Set<String>> friends = new LinkedHashMap<>();
        public Map<String, Map<String, Long>> incomingRequests = new LinkedHashMap<>();
        public Map<String, Set<String>> blocked = new LinkedHashMap<>();
        public Map<String, StoredConversation> conversations = new LinkedHashMap<>();
        public Map<String, List<StoredCallRecord>> callRecents = new LinkedHashMap<>();
        public Map<String, StoredTodoBoard> todoBoards = new LinkedHashMap<>();
        public List<StoredVoxelPost> voxelPosts = new ArrayList<>();
    }

    public static final class StoredTodoItem {
        public String itemId;
        public String text;
        public boolean done;
        public String authorName;
        public long updatedAtMs;
    }

    public static final class StoredTodoBoard {
        public String boardId;
        public String title;
        public List<String> memberUuids = new ArrayList<>();
        public List<StoredTodoItem> items = new ArrayList<>();
        public long updatedAtMs;
    }

    private final Path dataDir;
    private final Path stateFile;
    private final Path voiceNotesDir;
    private final JdbcTarget pgTarget;
    private final String pgRedactedEndpoint;
    private HikariDataSource dataSource;
    private boolean postgresActive;
    private RelayStateData state;

    public RelayPersistence(Path dataDir) {
        this(dataDir, "");
    }

    public RelayPersistence(Path dataDir, String databaseUrl) {
        this.dataDir = dataDir.toAbsolutePath().normalize();
        this.stateFile = this.dataDir.resolve("relay_state.json");
        this.voiceNotesDir = this.dataDir.resolve("voice_notes");
        this.pgTarget = parsePostgresUrl(databaseUrl);
        this.pgRedactedEndpoint = extractRedactedEndpoint(this.pgTarget);
        if (this.pgTarget != null) {
            this.dataSource = createHikariPool(this.pgTarget);
            this.postgresActive = this.dataSource != null && initPostgresTable();
            if (!this.postgresActive && this.dataSource != null) {
                closePoolQuietly();
            }
        }
        this.state = load();
    }

    public boolean isUsingPostgres() {
        return postgresActive;
    }

    public String storageDescription() {
        if (postgresActive) {
            return "PostgreSQL (DATABASE_URL -> " + pgRedactedEndpoint + ", HikariCP auto-reconnect)";
        }
        return "Local JSON (" + stateFile + ")";
    }

    public synchronized RelayStateData data() {
        return state;
    }

    /**
     * Parses Neon / Render / Heroku / standard PostgreSQL URLs into a pgjdbc connection target:
     * - Supports `postgres://user:pass@host[:port]/db[?params]`, `postgresql://...`, and `jdbc:postgresql://...`
     * - Translates libpq `channel_binding` to pgjdbc `channelBinding`
     * - Enforces `sslmode=require` on external hosts (e.g. `*.neon.tech`) when not explicitly specified
     * - Sets `prepareThreshold=0` on `-pooler` endpoints (Neon PgBouncer transaction mode) to avoid prepared statement conflicts
     */
    public static JdbcTarget parsePostgresUrl(String rawUrl) {
        if (rawUrl == null || rawUrl.isBlank()) {
            return null;
        }
        String trimmed = rawUrl.trim();
        // Strip accidental surrounding quotes from env files
        if ((trimmed.startsWith("\"") && trimmed.endsWith("\""))
            || (trimmed.startsWith("'") && trimmed.endsWith("'"))) {
            trimmed = trimmed.substring(1, trimmed.length() - 1).trim();
        }
        if (trimmed.isBlank()) {
            return null;
        }

        boolean alreadyJdbc = trimmed.startsWith("jdbc:postgresql://");
        String parseable;
        if (alreadyJdbc) {
            parseable = "postgresql://" + trimmed.substring("jdbc:postgresql://".length());
        } else if (trimmed.startsWith("postgres://")) {
            parseable = "postgresql://" + trimmed.substring("postgres://".length());
        } else if (trimmed.startsWith("postgresql://")) {
            parseable = trimmed;
        } else {
            return null;
        }

        try {
            URI uri = URI.create(parseable);
            String host = uri.getHost();
            if (host == null || host.isBlank()) return null;
            int port = uri.getPort() > 0 ? uri.getPort() : 5432;
            String path = uri.getPath() == null || uri.getPath().isBlank() ? "/postgres" : uri.getPath();

            Map<String, String> params = parseQueryParams(uri.getRawQuery());

            // Map libpq `channel_binding` parameter to pgjdbc's camelCase `channelBinding`
            if (params.containsKey("channel_binding")) {
                String cb = params.remove("channel_binding");
                params.putIfAbsent("channelBinding", cb);
            }

            // Ensure SSL is required for external hosts (e.g., Neon *.neon.tech) if not explicitly configured
            if (isExternalHost(host) && !containsKeyIgnoreCase(params, "sslmode")) {
                params.put("sslmode", "require");
            }

            // Neon PgBouncer transaction poolers (`-pooler.`) require client-side prepareThreshold=0
            if (isPooledHost(host) && !containsKeyIgnoreCase(params, "prepareThreshold")) {
                params.put("prepareThreshold", "0");
            }

            String queryStr = encodeQueryParams(params);
            String jdbc = "jdbc:postgresql://" + host + ":" + port + path
                + (queryStr.isEmpty() ? "" : "?" + queryStr);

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

    private static boolean isExternalHost(String host) {
        String lower = host.toLowerCase(Locale.ROOT);
        if ("localhost".equals(lower) || "127.0.0.1".equals(lower) || "::1".equals(lower)) {
            return false;
        }
        // Render private internal hostnames (e.g. dpg-xxx-a) have no dots; external FQDNs (e.g. *.neon.tech) do
        return lower.contains(".");
    }

    private static boolean isPooledHost(String host) {
        String lower = host.toLowerCase(Locale.ROOT);
        return lower.contains("-pooler.") || lower.contains("pgbouncer");
    }

    private static boolean containsKeyIgnoreCase(Map<String, String> map, String target) {
        for (String k : map.keySet()) {
            if (k.equalsIgnoreCase(target)) return true;
        }
        return false;
    }

    private static Map<String, String> parseQueryParams(String rawQuery) {
        Map<String, String> map = new LinkedHashMap<>();
        if (rawQuery == null || rawQuery.isBlank()) return map;
        for (String pair : rawQuery.split("&")) {
            if (pair.isBlank()) continue;
            int eq = pair.indexOf('=');
            if (eq >= 0) {
                String k = URLDecoder.decode(pair.substring(0, eq), StandardCharsets.UTF_8);
                String v = URLDecoder.decode(pair.substring(eq + 1), StandardCharsets.UTF_8);
                map.put(k, v);
            } else {
                map.put(URLDecoder.decode(pair, StandardCharsets.UTF_8), "");
            }
        }
        return map;
    }

    private static String encodeQueryParams(Map<String, String> params) {
        if (params.isEmpty()) return "";
        StringBuilder sb = new StringBuilder();
        for (Map.Entry<String, String> e : params.entrySet()) {
            if (sb.length() > 0) sb.append('&');
            sb.append(URLEncoder.encode(e.getKey(), StandardCharsets.UTF_8));
            if (e.getValue() != null && !e.getValue().isEmpty()) {
                sb.append('=').append(URLEncoder.encode(e.getValue(), StandardCharsets.UTF_8));
            }
        }
        return sb.toString();
    }

    private static String extractRedactedEndpoint(JdbcTarget target) {
        if (target == null) return "none";
        try {
            URI uri = URI.create("postgresql://" + target.jdbcUrl().substring("jdbc:postgresql://".length()));
            return uri.getHost() + (uri.getPath() != null ? uri.getPath() : "");
        } catch (Exception ex) {
            return "configured";
        }
    }

    private static HikariDataSource createHikariPool(JdbcTarget target) {
        try {
            HikariConfig hc = new HikariConfig();
            hc.setPoolName("voxphone-relay-pg");
            hc.setJdbcUrl(target.jdbcUrl());
            if (target.username() != null) {
                hc.setUsername(target.username());
            }
            if (target.password() != null) {
                hc.setPassword(target.password());
            }
            // Scale-to-zero friendly pooling for Neon Serverless Postgres:
            // minimumIdle=0 + keepaliveTime=0 allows idle compute to suspend cleanly without wasting CU-hours,
            // while maxLifetime=4m (< Neon's 5m suspend window) and connectionTimeout=25s handle cold starts smoothly.
            hc.setMinimumIdle(0);
            hc.setMaximumPoolSize(4);
            hc.setIdleTimeout(60_000L);
            hc.setMaxLifetime(240_000L);
            hc.setConnectionTimeout(25_000L);
            hc.setValidationTimeout(5_000L);
            hc.setKeepaliveTime(0L);
            hc.setInitializationFailTimeout(-1L); // let initPostgresTable() run with explicit retries
            hc.addDataSourceProperty("connectTimeout", "15");
            hc.addDataSourceProperty("socketTimeout", "30");
            hc.addDataSourceProperty("tcpKeepAlive", "true");
            hc.addDataSourceProperty("ApplicationName", "voxphone-relay");
            return new HikariDataSource(hc);
        } catch (Exception ex) {
            System.err.println("[VoxPhone Relay] Failed to initialize PostgreSQL pool: " + ex.getMessage());
            return null;
        }
    }

    private <T> T executePgWithRetry(String opName, SqlWork<T> work) throws SQLException {
        SQLException last = null;
        for (int attempt = 1; attempt <= MAX_PG_ATTEMPTS; attempt++) {
            try (Connection conn = dataSource.getConnection()) {
                return work.run(conn);
            } catch (SQLException ex) {
                last = ex;
                if (attempt < MAX_PG_ATTEMPTS) {
                    long delayMs = attempt * 750L;
                    System.err.println("[VoxPhone Relay] PostgreSQL " + opName + " attempt " + attempt
                        + " failed (" + ex.getMessage() + "); reconnecting in " + delayMs + "ms...");
                    try {
                        Thread.sleep(delayMs);
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        break;
                    }
                }
            }
        }
        throw last != null ? last : new SQLException("PostgreSQL " + opName + " failed");
    }

    private boolean initPostgresTable() {
        try {
            executePgWithRetry("initTable", conn -> {
                try (Statement stmt = conn.createStatement()) {
                    stmt.executeUpdate(
                        "CREATE TABLE IF NOT EXISTS voxphone_relay_state (" +
                        "id TEXT PRIMARY KEY, " +
                        "payload TEXT NOT NULL, " +
                        "updated_at BIGINT NOT NULL" +
                        ")"
                    );
                    stmt.executeUpdate(
                        "CREATE TABLE IF NOT EXISTS voxphone_voice_notes (" +
                        "note_id TEXT PRIMARY KEY, " +
                        "payload_b64 TEXT NOT NULL, " +
                        "duration_ms INTEGER NOT NULL, " +
                        "created_at BIGINT NOT NULL" +
                        ")"
                    );
                    stmt.executeUpdate(
                        "CREATE INDEX IF NOT EXISTS idx_voxphone_voice_notes_created_at " +
                        "ON voxphone_voice_notes (created_at)"
                    );
                }
                return null;
            });
            return true;
        } catch (Exception ex) {
            System.err.println("[VoxPhone Relay] PostgreSQL unavailable, falling back to local relay_state.json: " + ex.getMessage());
            return false;
        }
    }

    private RelayStateData load() {
        if (postgresActive && dataSource != null) {
            try {
                RelayStateData loaded = executePgWithRetry("load", conn -> {
                    try (PreparedStatement ps = conn.prepareStatement("SELECT payload FROM voxphone_relay_state WHERE id = ?")) {
                        ps.setString(1, STATE_ROW_ID);
                        try (ResultSet rs = ps.executeQuery()) {
                            if (rs.next()) {
                                return parseStateJson(rs.getString(1));
                            }
                        }
                    }
                    return null;
                });
                return loaded != null ? loaded : new RelayStateData();
            } catch (Exception ex) {
                System.err.println("[VoxPhone Relay] Failed to load state from PostgreSQL, falling back to file: " + ex.getMessage());
                postgresActive = false;
                closePoolQuietly();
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
            if (parsed.todoBoards == null) parsed.todoBoards = new LinkedHashMap<>();
            if (parsed.voxelPosts == null) parsed.voxelPosts = new ArrayList<>();
        }
        return parsed;
    }

    public synchronized void save() {
        String json = GSON.toJson(state);
        if (postgresActive && dataSource != null) {
            try {
                executePgWithRetry("save", conn -> {
                    try (PreparedStatement ps = conn.prepareStatement(
                        "INSERT INTO voxphone_relay_state (id, payload, updated_at) VALUES (?, ?, ?) " +
                        "ON CONFLICT (id) DO UPDATE SET payload = EXCLUDED.payload, updated_at = EXCLUDED.updated_at")) {
                        ps.setString(1, STATE_ROW_ID);
                        ps.setString(2, json);
                        ps.setLong(3, System.currentTimeMillis());
                        ps.executeUpdate();
                    }
                    return null;
                });
                return;
            } catch (Exception ex) {
                System.err.println("[VoxPhone Relay] Failed to persist state to PostgreSQL after retries: " + ex.getMessage());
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

    public synchronized boolean saveVoiceNote(String noteId, String payloadB64, int durationMs, long createdAtMs) {
        String safeId = sanitizeVoiceNoteId(noteId);
        if (safeId.isEmpty() || payloadB64 == null || payloadB64.isEmpty()) {
            return false;
        }
        if (postgresActive && dataSource != null) {
            try {
                executePgWithRetry("saveVoiceNote", conn -> {
                    try (PreparedStatement ps = conn.prepareStatement(
                        "INSERT INTO voxphone_voice_notes (note_id, payload_b64, duration_ms, created_at) VALUES (?, ?, ?, ?) " +
                        "ON CONFLICT (note_id) DO UPDATE SET payload_b64 = EXCLUDED.payload_b64, duration_ms = EXCLUDED.duration_ms, created_at = EXCLUDED.created_at")) {
                        ps.setString(1, safeId);
                        ps.setString(2, payloadB64);
                        ps.setInt(3, durationMs);
                        ps.setLong(4, createdAtMs);
                        ps.executeUpdate();
                    }
                    return null;
                });
                return true;
            } catch (Exception ex) {
                System.err.println("[VoxPhone Relay] Failed to store voice note in PostgreSQL: " + ex.getMessage());
                return false;
            }
        }
        try {
            Files.createDirectories(voiceNotesDir);
            StoredVoiceNote note = new StoredVoiceNote(safeId, payloadB64, durationMs, createdAtMs);
            Path target = voiceNotesDir.resolve(safeId + ".json");
            Files.writeString(target, GSON.toJson(note), StandardCharsets.UTF_8);
            return true;
        } catch (IOException ex) {
            System.err.println("[VoxPhone Relay] Failed to store local voice note: " + ex.getMessage());
            return false;
        }
    }

    public synchronized StoredVoiceNote loadVoiceNote(String noteId, long minCreatedAtMs) {
        String safeId = sanitizeVoiceNoteId(noteId);
        if (safeId.isEmpty()) return null;

        if (postgresActive && dataSource != null) {
            try {
                return executePgWithRetry("loadVoiceNote", conn -> {
                    try (PreparedStatement ps = conn.prepareStatement(
                        "SELECT payload_b64, duration_ms, created_at FROM voxphone_voice_notes WHERE note_id = ?")) {
                        ps.setString(1, safeId);
                        try (ResultSet rs = ps.executeQuery()) {
                            if (rs.next()) {
                                String b64 = rs.getString(1);
                                int dur = rs.getInt(2);
                                long created = rs.getLong(3);
                                if (created < minCreatedAtMs) {
                                    return null;
                                }
                                return new StoredVoiceNote(safeId, b64, dur, created);
                            }
                        }
                    }
                    return null;
                });
            } catch (Exception ex) {
                System.err.println("[VoxPhone Relay] Failed to load voice note from PostgreSQL: " + ex.getMessage());
                return null;
            }
        }

        Path target = voiceNotesDir.resolve(safeId + ".json");
        if (!Files.isRegularFile(target)) return null;
        try {
            StoredVoiceNote note = GSON.fromJson(Files.readString(target, StandardCharsets.UTF_8), StoredVoiceNote.class);
            if (note == null || note.createdAtMs() < minCreatedAtMs) {
                Files.deleteIfExists(target);
                return null;
            }
            return note;
        } catch (Exception ex) {
            return null;
        }
    }

    public synchronized int purgeExpiredVoiceNotes(long cutoffTimestampMs) {
        if (postgresActive && dataSource != null) {
            try {
                return executePgWithRetry("purgeVoiceNotes", conn -> {
                    try (PreparedStatement ps = conn.prepareStatement(
                        "DELETE FROM voxphone_voice_notes WHERE created_at < ?")) {
                        ps.setLong(1, cutoffTimestampMs);
                        return ps.executeUpdate();
                    }
                });
            } catch (Exception ex) {
                System.err.println("[VoxPhone Relay] Failed to purge expired PostgreSQL voice notes: " + ex.getMessage());
                return 0;
            }
        }

        int deleted = 0;
        if (!Files.isDirectory(voiceNotesDir)) return 0;
        try (var stream = Files.list(voiceNotesDir)) {
            List<Path> files = stream.filter(Files::isRegularFile).toList();
            for (Path p : files) {
                try {
                    StoredVoiceNote note = GSON.fromJson(Files.readString(p, StandardCharsets.UTF_8), StoredVoiceNote.class);
                    if (note == null || note.createdAtMs() < cutoffTimestampMs) {
                        if (Files.deleteIfExists(p)) {
                            deleted++;
                        }
                    }
                } catch (Exception ex) {
                    if (Files.deleteIfExists(p)) {
                        deleted++;
                    }
                }
            }
        } catch (IOException ignored) {
        }
        return deleted;
    }

    private static String sanitizeVoiceNoteId(String raw) {
        if (raw == null || raw.isBlank()) return "";
        StringBuilder sb = new StringBuilder(Math.min(48, raw.length()));
        for (int i = 0; i < raw.length() && sb.length() < 48; i++) {
            char c = raw.charAt(i);
            if ((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '_') {
                sb.append(c);
            }
        }
        return sb.toString();
    }

    private void closePoolQuietly() {
        if (dataSource != null) {
            try {
                dataSource.close();
            } catch (Exception ignored) {
            }
            dataSource = null;
        }
    }

    @Override
    public synchronized void close() {
        closePoolQuietly();
    }
}

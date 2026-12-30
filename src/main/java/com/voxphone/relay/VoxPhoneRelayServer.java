package com.voxphone.relay;

import com.google.gson.Gson;
import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.buffer.Unpooled;
import io.netty.channel.*;
import io.netty.channel.group.ChannelGroup;
import io.netty.channel.group.DefaultChannelGroup;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.handler.codec.http.*;
import io.netty.handler.codec.http.websocketx.*;
import io.netty.util.concurrent.GlobalEventExecutor;

import java.net.InetSocketAddress;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;

/**
 * Standalone Render.com + Playit.gg + Local VoxPhone Relay Server (Java 21 + Netty):
 * - Binds to 0.0.0.0:${PORT:-8765}
 * - On the SAME port: responds HTTP 200 OK ("OK") to GET / and GET /health (plus HEAD) for Render health checks,
 *   while upgrading WebSocket connections cleanly (supporting ws:// and TLS-terminated wss:// behind Render!)
 * - 15-second WebSocket Ping/Pong keep-alive preventing Render/Playit idle disconnects
 * - Optional RELAY_PASSCODE / --passcode protection
 * - Optional PostgreSQL persistence via DATABASE_URL (falls back cleanly to relay_state.json)
 */
public final class VoxPhoneRelayServer {
    private static final Gson GSON = new Gson();
    private static final int MAX_VOICE_B64_CHARS = 12_288;
    private static final int MAX_VOICE_NOTE_B64_CHARS = 132_000;
    private static final int MAX_VOICE_NOTE_DURATION_MS = 15_000;
    private static final long VOICE_NOTE_TTL_MS = 48L * 3600L * 1000L;
    private static final int MAX_WS_PAYLOAD_BYTES = 2 * 1024 * 1024;
    private static final Set<String> ALLOWED_GIF_HOSTS = Set.of(
        "media.giphy.com", "i.giphy.com",
        "media0.giphy.com", "media1.giphy.com", "media2.giphy.com", "media3.giphy.com", "media4.giphy.com",
        "media.tenor.com", "c.tenor.com"
    );
    private static final HttpClient GIF_HTTP = HttpClient.newBuilder()
        .connectTimeout(Duration.ofSeconds(6))
        .followRedirects(HttpClient.Redirect.NORMAL)
        .build();

    private static final class ClientSession {
        final Channel channel;
        final UUID uuid;
        volatile String username;
        volatile String presence;

        ClientSession(Channel channel, UUID uuid, String username, String presence) {
            this.channel = channel;
            this.uuid = uuid;
            this.username = username;
            this.presence = presence == null || presence.isBlank() ? "Main Menu" : presence;
        }
    }

    private static final class CallSession {
        final String callId;
        final UUID caller;
        final UUID callee;
        final boolean videoRequested;
        String state; // RINGING, ACTIVE_VOICE, FACETIME_REQUESTED, ACTIVE_FACETIME
        long startedAtMs;
        boolean callerMuted;
        boolean calleeMuted;
        boolean callerVideo = true;
        boolean calleeVideo = true;
        UUID faceTimeRequester;

        CallSession(String callId, UUID caller, UUID callee, boolean videoRequested) {
            this.callId = callId;
            this.caller = caller;
            this.callee = callee;
            this.videoRequested = videoRequested;
            this.state = "RINGING";
        }

        UUID peerOf(UUID self) {
            return caller.equals(self) ? callee : caller;
        }
    }

    private final RelayConfig config;
    private final RelayPersistence persistence;
    private final Map<UUID, ClientSession> sessionsByUuid = new ConcurrentHashMap<>();
    private final Map<Channel, ClientSession> sessionsByChannel = new ConcurrentHashMap<>();
    private final Map<UUID, CallSession> callsByPlayer = new ConcurrentHashMap<>();
    private final Map<String, long[]> rateBuckets = new ConcurrentHashMap<>();
    private final ChannelGroup activeWsChannels = new DefaultChannelGroup(GlobalEventExecutor.INSTANCE);

    private final ScheduledExecutorService keepAliveScheduler = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "voxphone-relay-ping");
        t.setDaemon(true);
        return t;
    });

    private final CountDownLatch startedLatch = new CountDownLatch(1);
    private EventLoopGroup bossGroup;
    private EventLoopGroup workerGroup;
    private Channel serverChannel;
    private volatile int boundPort = -1;

    public VoxPhoneRelayServer(RelayConfig config) {
        this.config = config;
        this.persistence = new RelayPersistence(config.dataDir(), config.databaseUrl());
    }

    public int getPort() {
        return boundPort > 0 ? boundPort : config.port();
    }

    public boolean awaitStarted(long timeoutMs) throws InterruptedException {
        return startedLatch.await(timeoutMs, TimeUnit.MILLISECONDS);
    }

    public int activeAuthenticatedCount() {
        return sessionsByUuid.size();
    }

    public int purgeExpiredVoiceNotes(long cutoffTimestampMs) {
        return persistence.purgeExpiredVoiceNotes(cutoffTimestampMs);
    }

    public boolean storeVoiceNoteForTest(String noteId, String payloadB64, int durationMs, long createdAtMs) {
        return persistence.saveVoiceNote(noteId, payloadB64, durationMs, createdAtMs);
    }

    public void start() {
        Thread serverThread = new Thread(this::runServer, "voxphone-relay-netty");
        serverThread.setDaemon(false);
        serverThread.start();
    }

    private void runServer() {
        bossGroup = new NioEventLoopGroup(1);
        workerGroup = new NioEventLoopGroup();
        try {
            ServerBootstrap b = new ServerBootstrap();
            b.group(bossGroup, workerGroup)
                .channel(NioServerSocketChannel.class)
                .option(ChannelOption.SO_REUSEADDR, true)
                .childOption(ChannelOption.TCP_NODELAY, true)
                .childOption(ChannelOption.SO_KEEPALIVE, true)
                .childHandler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel ch) {
                        ChannelPipeline p = ch.pipeline();
                        p.addLast(new HttpServerCodec());
                        p.addLast(new HttpObjectAggregator(MAX_WS_PAYLOAD_BYTES));
                        p.addLast(new HttpHealthCheckHandler());
                        p.addLast(new WebSocketServerProtocolHandler(
                            WebSocketServerProtocolConfig.newBuilder()
                                .websocketPath("/")
                                .checkStartsWith(true)
                                .maxFramePayloadLength(MAX_WS_PAYLOAD_BYTES)
                                .allowExtensions(true)
                                .handleCloseFrames(true)
                                .build()
                        ));
                        p.addLast(new RelayWebSocketHandler());
                    }
                });

            ChannelFuture bindFuture = b.bind(new InetSocketAddress("0.0.0.0", config.port())).sync();
            serverChannel = bindFuture.channel();
            boundPort = ((InetSocketAddress) serverChannel.localAddress()).getPort();
            startedLatch.countDown();

            keepAliveScheduler.scheduleAtFixedRate(this::sendKeepAlivePings, 15, 15, TimeUnit.SECONDS);
            runVoiceNoteCleanup("startup");
            keepAliveScheduler.scheduleAtFixedRate(() -> runVoiceNoteCleanup("periodic"), 30, 30, TimeUnit.MINUTES);

            System.out.println("====================================================");
            System.out.println("  VoxPhone Standalone Relay Server READY");
            System.out.println("  Bind Address   : 0.0.0.0:" + boundPort + " (HTTP Health + WebSocket)");
            System.out.println("  Health Routes  : GET / and GET /health -> 200 OK");
            System.out.println("  Passcode Gate  : " + (config.requiresPasscode() ? "ENABLED" : "OFF (public)"));
            System.out.println("  Storage Mode   : " + persistence.storageDescription());
            System.out.println("  Media Ceilings : FaceTime <= " + config.maxFrameKb() + " KB | Photos <= " + config.maxPhotoKb() + " KB");
            System.out.println("  Keep-Alive     : 15s WebSocket Ping/Pong");
            System.out.println("====================================================");

            serverChannel.closeFuture().sync();
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
        } catch (Exception ex) {
            System.err.println("[VoxPhone Relay] Fatal server error: " + ex.getMessage());
            ex.printStackTrace(System.err);
        } finally {
            keepAliveScheduler.shutdownNow();
            if (bossGroup != null) bossGroup.shutdownGracefully();
            if (workerGroup != null) workerGroup.shutdownGracefully();
        }
    }

    /**
     * Responds HTTP 200 OK ("OK") to Render.com health probes (GET/HEAD / and /health) on the same port,
     * while passing WebSocket upgrade requests straight through to WebSocketServerProtocolHandler.
     */
    private static final class HttpHealthCheckHandler extends SimpleChannelInboundHandler<FullHttpRequest> {
        @Override
        protected void channelRead0(ChannelHandlerContext ctx, FullHttpRequest req) {
            String upgrade = req.headers().get(HttpHeaderNames.UPGRADE);
            boolean isWsUpgrade = upgrade != null && upgrade.equalsIgnoreCase("websocket");
            if (isWsUpgrade) {
                ctx.fireChannelRead(req.retain());
                return;
            }

            String rawUri = req.uri();
            int q = rawUri.indexOf('?');
            String path = q >= 0 ? rawUri.substring(0, q) : rawUri;

            boolean isHealthPath = "/".equals(path) || "/health".equals(path);
            boolean isGetOrHead = HttpMethod.GET.equals(req.method()) || HttpMethod.HEAD.equals(req.method());

            if (isHealthPath && isGetOrHead) {
                byte[] bodyBytes = HttpMethod.HEAD.equals(req.method())
                    ? new byte[0]
                    : "OK".getBytes(StandardCharsets.UTF_8);
                DefaultFullHttpResponse resp = new DefaultFullHttpResponse(
                    HttpVersion.HTTP_1_1,
                    HttpResponseStatus.OK,
                    Unpooled.wrappedBuffer(bodyBytes)
                );
                resp.headers().set(HttpHeaderNames.CONTENT_TYPE, "text/plain; charset=UTF-8");
                resp.headers().setInt(HttpHeaderNames.CONTENT_LENGTH, bodyBytes.length);
                resp.headers().set(HttpHeaderNames.CONNECTION, HttpHeaderValues.CLOSE);
                ctx.writeAndFlush(resp).addListener(ChannelFutureListener.CLOSE);
            } else {
                byte[] bodyBytes = "Not Found".getBytes(StandardCharsets.UTF_8);
                DefaultFullHttpResponse resp = new DefaultFullHttpResponse(
                    HttpVersion.HTTP_1_1,
                    HttpResponseStatus.NOT_FOUND,
                    Unpooled.wrappedBuffer(bodyBytes)
                );
                resp.headers().set(HttpHeaderNames.CONTENT_TYPE, "text/plain; charset=UTF-8");
                resp.headers().setInt(HttpHeaderNames.CONTENT_LENGTH, bodyBytes.length);
                resp.headers().set(HttpHeaderNames.CONNECTION, HttpHeaderValues.CLOSE);
                ctx.writeAndFlush(resp).addListener(ChannelFutureListener.CLOSE);
            }
        }
    }

    private final class RelayWebSocketHandler extends SimpleChannelInboundHandler<WebSocketFrame> {
        @Override
        public void userEventTriggered(ChannelHandlerContext ctx, Object evt) throws Exception {
            if (evt instanceof WebSocketServerProtocolHandler.HandshakeComplete) {
                activeWsChannels.add(ctx.channel());
                logConnectionCount("WebSocket connected from " + ctx.channel().remoteAddress());
            }
            super.userEventTriggered(ctx, evt);
        }

        @Override
        protected void channelRead0(ChannelHandlerContext ctx, WebSocketFrame frame) {
            if (frame instanceof TextWebSocketFrame textFrame) {
                onTextMessage(ctx.channel(), textFrame.text());
            } else if (frame instanceof PingWebSocketFrame ping) {
                ctx.writeAndFlush(new PongWebSocketFrame(ping.content().retain()));
            }
            // PongWebSocketFrame is silently accepted as keep-alive confirmation
        }

        @Override
        public void channelInactive(ChannelHandlerContext ctx) throws Exception {
            activeWsChannels.remove(ctx.channel());
            handleDisconnect(ctx.channel());
            super.channelInactive(ctx);
        }

        @Override
        public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
            System.err.println("[VoxPhone Relay] Channel error: " + cause.getMessage());
            ctx.close();
        }
    }

    private void sendKeepAlivePings() {
        for (Channel ch : activeWsChannels) {
            try {
                if (ch != null && ch.isActive()) {
                    ch.writeAndFlush(new PingWebSocketFrame(Unpooled.wrappedBuffer("vp".getBytes(StandardCharsets.UTF_8))));
                }
            } catch (Exception ignored) {
            }
        }
    }

    private void handleDisconnect(Channel ch) {
        ClientSession session = sessionsByChannel.remove(ch);
        if (session != null) {
            sessionsByUuid.remove(session.uuid, session);
            synchronized (persistence) {
                RelayPersistence.AccountRecord acc = persistence.data().accounts.get(session.uuid.toString());
                if (acc != null) {
                    acc.lastSeenMs = System.currentTimeMillis();
                }
                persistence.save();
            }
            cleanupCallsOnDisconnect(session.uuid);
            broadcastFriendUpdatesToFriendsOf(session.uuid);
            logConnectionCount("Player disconnected: " + session.username);
        }
    }

    private void onTextMessage(Channel ch, String raw) {
        if (raw == null || raw.isBlank()) return;
        JsonObject msg;
        try {
            JsonElement parsed = JsonParser.parseString(raw);
            if (!parsed.isJsonObject()) return;
            msg = parsed.getAsJsonObject();
        } catch (Exception ex) {
            return;
        }

        String type = str(msg, "type");
        if ("auth".equals(type)) {
            handleAuth(ch, msg);
            return;
        }
        if ("ping".equals(type)) {
            JsonObject pong = new JsonObject();
            pong.addProperty("type", "pong");
            pong.addProperty("ts", System.currentTimeMillis());
            safeSend(ch, pong);
            return;
        }

        ClientSession session = sessionsByChannel.get(ch);
        if (session == null) {
            sendError(ch, "auth_error", "Not authenticated with Relay Server.");
            return;
        }

        switch (type) {
            case "presence" -> handlePresence(session, msg);
            case "friend_action" -> {
                if (!allowRate("fr:" + session.uuid, 25, 60_000L)) {
                    sendFriendAck(session, false, "Slow down — too many friend actions.");
                    return;
                }
                handleFriendAction(session, msg);
            }
            case "send_message" -> {
                if (!allowRate("msg:" + session.uuid, 45, 60_000L)) {
                    sendToast(session.channel, "ERROR", "Rate Limit", "Slow down — sending too fast.", session.uuid);
                    return;
                }
                handleSendMessage(session, msg);
            }
            case "send_voice_note" -> {
                if (!allowRate("vnote:" + session.uuid, 12, 60_000L)) {
                    sendToast(session.channel, "ERROR", "Rate Limit", "Slow down — wait before sending another voice note.", session.uuid);
                    return;
                }
                handleSendVoiceNote(session, msg);
            }
            case "fetch_voice_note" -> {
                if (!allowRate("vfet:" + session.uuid, 30, 60_000L)) {
                    return;
                }
                handleFetchVoiceNote(session, msg);
            }
            case "gif_search" -> {
                if (!allowRate("gifs:" + session.uuid, 20, 60_000L)) {
                    sendGifSearchError(session, str(msg, "query"), "Slow down — too many GIF searches.");
                    return;
                }
                handleGifSearch(session, msg);
            }
            case "send_gif" -> {
                if (!allowRate("sgif:" + session.uuid, 25, 60_000L)) {
                    sendToast(session.channel, "ERROR", "Rate Limit", "Slow down — sending GIFs too fast.", session.uuid);
                    return;
                }
                handleSendGif(session, msg);
            }
            case "voxelgram_create" -> {
                if (!allowRate("vgcr:" + session.uuid, 12, 60_000L)) {
                    sendSimpleAck(session, "voxelgram_ack", false, "Slow down — posting too fast.");
                    return;
                }
                handleVoxelGramCreate(session, msg);
            }
            case "voxelgram_like" -> {
                if (!allowRate("vglk:" + session.uuid, 60, 60_000L)) {
                    return;
                }
                handleVoxelGramLike(session, msg);
            }
            case "voxelgram_delete" -> handleVoxelGramDelete(session, msg);
            case "create_group" -> {
                if (!allowRate("grp:" + session.uuid, 8, 60_000L)) {
                    sendToast(session.channel, "ERROR", "Rate Limit", "Please wait before creating another group.", session.uuid);
                    return;
                }
                handleCreateGroup(session, msg);
            }
            case "call_action" -> handleCallAction(session, msg);
            case "voice_audio" -> handleVoiceAudio(session, msg);
            case "video_frame" -> handleVideoFrame(session, msg);
            case "p2p_offer", "p2p_candidate", "p2p_ready" -> {
                if (!allowRate("p2p:" + session.uuid, 40, 60_000L)) {
                    return;
                }
                handleP2pSignalForward(session, type, msg);
            }
            case "game_invite" -> {
                if (!allowRate("ginv:" + session.uuid, 25, 60_000L)) {
                    sendGameAck(session, false, "Slow down — too many game invites.");
                    return;
                }
                handleGameInvite(session, msg, null);
            }
            case "game_accept" -> {
                if (!allowRate("ginv:" + session.uuid, 25, 60_000L)) {
                    sendGameAck(session, false, "Slow down — too many game invites.");
                    return;
                }
                handleGameInvite(session, msg, "ACCEPT");
            }
            case "game_decline" -> {
                if (!allowRate("ginv:" + session.uuid, 25, 60_000L)) {
                    sendGameAck(session, false, "Slow down — too many game invites.");
                    return;
                }
                handleGameInvite(session, msg, "DECLINE");
            }
            case "game_move" -> {
                if (!allowRate("gmov:" + session.uuid, 120, 60_000L)) {
                    return;
                }
                handleGamePayloadForward(session, msg, "game_move", "move");
            }
            case "game_state" -> {
                if (!allowRate("gsta:" + session.uuid, 120, 60_000L)) {
                    return;
                }
                handleGamePayloadForward(session, msg, "game_state", "state");
            }
            case "waypoint_share" -> {
                if (!allowRate("wp:" + session.uuid, 25, 60_000L)) {
                    sendSimpleAck(session, "waypoint_ack", false, "Slow down — too many waypoint shares.");
                    return;
                }
                handleWaypointShare(session, msg);
            }
            case "todo_action" -> {
                if (!allowRate("todo:" + session.uuid, 60, 60_000L)) {
                    sendSimpleAck(session, "todo_ack", false, "Slow down — too many checklist updates.");
                    return;
                }
                handleTodoAction(session, msg);
            }
            case "yt_sync_invite" -> {
                if (!allowRate("yti:" + session.uuid, 25, 60_000L)) {
                    sendYtSyncAck(session, false, "", "", "Slow down — too many Watch Together invites.");
                    return;
                }
                handleYtSyncInvite(session, msg);
            }
            case "yt_sync_state" -> {
                if (!allowRate("yts:" + session.uuid, 90, 60_000L)) {
                    return;
                }
                handleYtSyncState(session, msg);
            }
            case "request_sync" -> sendFullSync(session);
            default -> {
            }
        }
    }

    /** Lightweight sliding-window rate limiter protecting public Render/VPS relays from spam. */
    private boolean allowRate(String key, int maxEvents, long windowMs) {
        long now = System.currentTimeMillis();
        long[] bucket = rateBuckets.computeIfAbsent(key, k -> new long[]{now, 0L});
        synchronized (bucket) {
            if (now - bucket[0] >= windowMs) {
                bucket[0] = now;
                bucket[1] = 1L;
                return true;
            }
            if (bucket[1] < maxEvents) {
                bucket[1]++;
                return true;
            }
            return false;
        }
    }

    private void handleAuth(Channel ch, JsonObject msg) {
        String providedPass = str(msg, "passcode");
        if (config.requiresPasscode() && !config.passcode().equals(providedPass)) {
            sendError(ch, "auth_error", "Invalid Relay passcode. Check Settings -> Network.");
            closeWithCode(ch, 4003, "Invalid passcode");
            return;
        }

        String uuidStr = str(msg, "uuid");
        String username = sanitizeUsername(str(msg, "username"));
        String authToken = str(msg, "authToken").trim();
        String presence = str(msg, "presence");

        if (username.isEmpty() || authToken.length() < 8) {
            sendError(ch, "auth_error", "Invalid identity payload.");
            closeWithCode(ch, 4001, "Invalid identity");
            return;
        }

        UUID uuid;
        try {
            uuid = UUID.fromString(uuidStr);
        } catch (Exception ex) {
            sendError(ch, "auth_error", "Invalid UUID.");
            closeWithCode(ch, 4001, "Invalid UUID");
            return;
        }

        synchronized (persistence) {
            RelayPersistence.RelayStateData data = persistence.data();
            String key = uuid.toString();
            RelayPersistence.AccountRecord existing = data.accounts.get(key);
            if (existing != null) {
                if (existing.authToken != null && !existing.authToken.isBlank() && !existing.authToken.equals(authToken)) {
                    sendError(ch, "auth_error", "Auth token mismatch for this account (anti-spoof protection).");
                    closeWithCode(ch, 4003, "Token mismatch");
                    return;
                }
                if (existing.authToken == null || existing.authToken.isBlank()) {
                    existing.authToken = authToken;
                }
                existing.username = username;
                existing.lastSeenMs = System.currentTimeMillis();
            } else {
                boolean usernameClaimed = data.accounts.values().stream()
                    .anyMatch(a -> a.username != null && a.username.equalsIgnoreCase(username) && !key.equals(a.uuid));
                if (usernameClaimed) {
                    sendError(ch, "auth_error", "Username '" + username + "' is already bound to another account on this Relay.");
                    closeWithCode(ch, 4003, "Username claimed");
                    return;
                }
                RelayPersistence.AccountRecord acc = new RelayPersistence.AccountRecord();
                acc.uuid = key;
                acc.username = username;
                acc.authToken = authToken;
                acc.lastSeenMs = System.currentTimeMillis();
                data.accounts.put(key, acc);
            }
            persistence.save();
        }

        ClientSession previous = sessionsByUuid.get(uuid);
        if (previous != null && previous.channel != ch) {
            sessionsByChannel.remove(previous.channel);
            closeWithCode(previous.channel, 4000, "Replaced by newer connection");
        }

        ClientSession session = new ClientSession(ch, uuid, username, presence);
        sessionsByUuid.put(uuid, session);
        sessionsByChannel.put(ch, session);

        JsonObject ok = new JsonObject();
        ok.addProperty("type", "auth_ok");
        ok.addProperty("uuid", uuid.toString());
        ok.addProperty("username", username);
        ok.addProperty("onlineUsers", sessionsByUuid.size());
        JsonObject limitsObj = new JsonObject();
        limitsObj.addProperty("maxFrameKb", config.maxFrameKb());
        limitsObj.addProperty("maxPhotoKb", config.maxPhotoKb());
        ok.add("limits", limitsObj);
        safeSend(ch, ok);

        sendFullSync(session);
        broadcastFriendUpdatesToFriendsOf(uuid);
        logConnectionCount("Authenticated: " + username + " (" + session.presence + ")");
    }

    private void handlePresence(ClientSession session, JsonObject msg) {
        String status = str(msg, "status");
        if (status.isEmpty()) status = "Main Menu";
        if (status.length() > 32) status = status.substring(0, 32);
        if (!status.equals(session.presence)) {
            session.presence = status;
            broadcastFriendUpdatesToFriendsOf(session.uuid);
        }
    }

    private void handleFriendAction(ClientSession session, JsonObject msg) {
        String action = str(msg, "action").toUpperCase(Locale.ROOT);
        String targetUsername = str(msg, "targetUsername").trim();
        UUID targetUuid = parseUuidOrNull(str(msg, "targetUuid"));
        UUID actor = session.uuid;

        switch (action) {
            case "SEND_BY_USERNAME" -> {
                if (targetUsername.isEmpty()) {
                    sendFriendAck(session, false, "Enter a Minecraft username first.");
                    return;
                }
                RelayPersistence.AccountRecord targetAcc;
                synchronized (persistence) {
                    targetAcc = findAccountByUsernameIgnoreCase(targetUsername);
                }
                if (targetAcc == null) {
                    sendFriendAck(session, false, "User '" + targetUsername + "' has not registered with this Relay yet.");
                    return;
                }
                UUID targetId = UUID.fromString(targetAcc.uuid);
                if (targetId.equals(actor)) {
                    sendFriendAck(session, false, "You cannot add yourself as a friend.");
                    return;
                }

                String ackMsg;
                boolean ok;
                synchronized (persistence) {
                    RelayPersistence.RelayStateData data = persistence.data();
                    String aKey = actor.toString();
                    String tKey = targetId.toString();

                    if (setFor(data.blocked, tKey).contains(aKey)) {
                        ok = false;
                        ackMsg = "Cannot send friend request to " + targetAcc.username + ".";
                    } else if (setFor(data.blocked, aKey).contains(tKey)) {
                        ok = false;
                        ackMsg = "Unblock " + targetAcc.username + " first.";
                    } else if (setFor(data.friends, aKey).contains(tKey)) {
                        ok = false;
                        ackMsg = "Already friends with " + targetAcc.username + ".";
                    } else if (mapFor(data.incomingRequests, tKey).containsKey(aKey)) {
                        ok = false;
                        ackMsg = "Request already sent to " + targetAcc.username + ".";
                    } else if (mapFor(data.incomingRequests, aKey).remove(tKey) != null) {
                        setFor(data.friends, aKey).add(tKey);
                        setFor(data.friends, tKey).add(aKey);
                        persistence.save();
                        ok = true;
                        ackMsg = "You and " + targetAcc.username + " are now friends!";
                        notifyToast(targetId, "FRIEND_ACCEPTED", "Friend Added", session.username + " accepted your request!", actor);
                    } else {
                        mapFor(data.incomingRequests, tKey).put(aKey, System.currentTimeMillis());
                        persistence.save();
                        ok = true;
                        ackMsg = "Friend request sent to " + targetAcc.username + "!";
                        notifyToast(targetId, "FRIEND_REQUEST", "Friend Request", session.username + " wants to be friends", actor);
                    }
                }
                sendFriendAck(session, ok, ackMsg);
                if (ok) {
                    sendFriendsSync(session);
                    ClientSession targetSess = sessionsByUuid.get(targetId);
                    if (targetSess != null) {
                        sendFriendsSync(targetSess);
                    }
                }
            }
            case "ACCEPT" -> {
                if (targetUuid == null) {
                    sendFriendAck(session, false, "Invalid request target.");
                    return;
                }
                String otherName;
                boolean accepted;
                synchronized (persistence) {
                    RelayPersistence.RelayStateData data = persistence.data();
                    String aKey = actor.toString();
                    String tKey = targetUuid.toString();
                    otherName = usernameFor(tKey);
                    accepted = mapFor(data.incomingRequests, aKey).remove(tKey) != null;
                    if (accepted) {
                        mapFor(data.incomingRequests, tKey).remove(aKey);
                        setFor(data.friends, aKey).add(tKey);
                        setFor(data.friends, tKey).add(aKey);
                        persistence.save();
                    }
                }
                sendFriendAck(session, accepted, accepted ? "Accepted " + otherName + "'s friend request!" : "Request no longer pending.");
                if (accepted) {
                    sendFriendsSync(session);
                    ClientSession other = sessionsByUuid.get(targetUuid);
                    if (other != null) {
                        sendFriendsSync(other);
                        notifyToast(targetUuid, "FRIEND_ACCEPTED", "Friend Accepted", session.username + " accepted your request!", actor);
                    }
                }
            }
            case "DECLINE" -> {
                if (targetUuid == null) return;
                synchronized (persistence) {
                    mapFor(persistence.data().incomingRequests, actor.toString()).remove(targetUuid.toString());
                    persistence.save();
                }
                sendFriendAck(session, true, "Declined friend request.");
                sendFriendsSync(session);
                ClientSession other = sessionsByUuid.get(targetUuid);
                if (other != null) sendFriendsSync(other);
            }
            case "CANCEL_SENT" -> {
                if (targetUuid == null) return;
                synchronized (persistence) {
                    mapFor(persistence.data().incomingRequests, targetUuid.toString()).remove(actor.toString());
                    persistence.save();
                }
                sendFriendAck(session, true, "Cancelled sent request.");
                sendFriendsSync(session);
                ClientSession other = sessionsByUuid.get(targetUuid);
                if (other != null) sendFriendsSync(other);
            }
            case "REMOVE_FRIEND" -> {
                if (targetUuid == null) return;
                synchronized (persistence) {
                    setFor(persistence.data().friends, actor.toString()).remove(targetUuid.toString());
                    setFor(persistence.data().friends, targetUuid.toString()).remove(actor.toString());
                    persistence.save();
                }
                sendFriendAck(session, true, "Removed friend.");
                sendFriendsSync(session);
                ClientSession other = sessionsByUuid.get(targetUuid);
                if (other != null) sendFriendsSync(other);
            }
            case "BLOCK" -> {
                if (targetUuid == null) return;
                synchronized (persistence) {
                    String aKey = actor.toString();
                    String tKey = targetUuid.toString();
                    setFor(persistence.data().friends, aKey).remove(tKey);
                    setFor(persistence.data().friends, tKey).remove(aKey);
                    mapFor(persistence.data().incomingRequests, aKey).remove(tKey);
                    mapFor(persistence.data().incomingRequests, tKey).remove(aKey);
                    setFor(persistence.data().blocked, aKey).add(tKey);
                    persistence.save();
                }
                sendFriendAck(session, true, "User blocked.");
                sendFriendsSync(session);
                ClientSession other = sessionsByUuid.get(targetUuid);
                if (other != null) sendFriendsSync(other);
            }
            case "UNBLOCK" -> {
                if (targetUuid == null) return;
                synchronized (persistence) {
                    setFor(persistence.data().blocked, actor.toString()).remove(targetUuid.toString());
                    persistence.save();
                }
                sendFriendAck(session, true, "User unblocked.");
                sendFriendsSync(session);
            }
            default -> sendFriendAck(session, false, "Unknown friend action.");
        }
    }

    private void handleSendMessage(ClientSession session, JsonObject msg) {
        String convId = str(msg, "conversationId").trim();
        UUID targetUuid = parseUuidOrNull(str(msg, "targetUuid"));
        String text = str(msg, "text").trim();
        String photoName = str(msg, "photoName").trim();
        String photoB64 = str(msg, "photoB64").trim();

        if (text.length() > 350) text = text.substring(0, 350);
        if (photoB64.length() > config.maxPhotoBase64Chars()) {
            sendToast(session.channel, "ERROR", "Photo Too Large", "Max relay photo limit is " + config.maxPhotoKb() + " KB.", session.uuid);
            return;
        }
        if (text.isEmpty() && photoB64.isEmpty()) {
            return;
        }

        RelayPersistence.StoredConversation conv;
        RelayPersistence.StoredMessage stored;
        synchronized (persistence) {
            RelayPersistence.RelayStateData data = persistence.data();
            if (convId.isEmpty()) {
                if (targetUuid == null || targetUuid.equals(session.uuid)) {
                    return;
                }
                String aKey = session.uuid.toString();
                String tKey = targetUuid.toString();
                if (setFor(data.blocked, tKey).contains(aKey) || setFor(data.blocked, aKey).contains(tKey)) {
                    sendToast(session.channel, "ERROR", "Message Blocked", "Cannot message this user.", targetUuid);
                    return;
                }
                convId = dmConversationId(session.uuid, targetUuid);
                conv = data.conversations.computeIfAbsent(convId, id -> {
                    RelayPersistence.StoredConversation c = new RelayPersistence.StoredConversation();
                    c.conversationId = id;
                    c.group = false;
                    c.title = "";
                    c.memberUuids.add(aKey);
                    c.memberUuids.add(tKey);
                    return c;
                });
            } else {
                conv = data.conversations.get(convId);
                if (conv == null || !conv.memberUuids.contains(session.uuid.toString())) {
                    return;
                }
            }

            stored = new RelayPersistence.StoredMessage();
            stored.messageId = UUID.randomUUID().toString();
            stored.conversationId = conv.conversationId;
            stored.senderUuid = session.uuid.toString();
            stored.senderName = session.username;
            stored.timestampMs = System.currentTimeMillis();
            stored.text = text;
            stored.photoName = photoName;
            stored.photoB64 = photoB64;

            conv.messages.add(stored);
            while (conv.messages.size() > 80) {
                conv.messages.remove(0);
            }
            conv.updatedAtMs = stored.timestampMs;
            persistence.save();
        }

        for (String memberStr : conv.memberUuids) {
            UUID memberId = parseUuidOrNull(memberStr);
            if (memberId == null) continue;
            ClientSession memberSess = sessionsByUuid.get(memberId);
            if (memberSess != null) {
                JsonObject pkt = new JsonObject();
                pkt.addProperty("type", "chat_message");
                pkt.addProperty("conversationId", conv.conversationId);
                pkt.addProperty("title", resolveConversationTitleFor(conv, memberId));
                pkt.addProperty("group", conv.group);
                pkt.add("message", serializeMessage(stored));
                safeSend(memberSess.channel, pkt);

                if (!memberId.equals(session.uuid)) {
                    String preview = text.isEmpty() ? "[Photo]" : text;
                    sendToast(memberSess.channel, "MESSAGE", session.username, preview, session.uuid);
                }
            }
        }
    }

    private void runVoiceNoteCleanup(String trigger) {
        try {
            long cutoff = System.currentTimeMillis() - VOICE_NOTE_TTL_MS;
            int purged = persistence.purgeExpiredVoiceNotes(cutoff);
            if (purged > 0 || "startup".equals(trigger)) {
                System.out.println("[VoxPhone Relay] Voice note cleanup (" + trigger + "): purged " + purged + " expired note(s) (>48h)");
            }
        } catch (Exception ex) {
            System.err.println("[VoxPhone Relay] Voice note cleanup failed: " + ex.getMessage());
        }
    }

    private void handleSendVoiceNote(ClientSession session, JsonObject msg) {
        String convId = str(msg, "conversationId").trim();
        UUID targetUuid = parseUuidOrNull(str(msg, "targetUuid"));
        int durationMs = msg.has("durationMs") ? msg.get("durationMs").getAsInt() : 0;
        String audioB64 = str(msg, "audioB64").trim();

        if (durationMs < 200 || durationMs > MAX_VOICE_NOTE_DURATION_MS) {
            sendToast(session.channel, "ERROR", "Voice Note Rejected", "Voice notes must be 1–15 seconds long.", session.uuid);
            return;
        }
        if (audioB64.isEmpty() || audioB64.length() > MAX_VOICE_NOTE_B64_CHARS) {
            sendToast(session.channel, "ERROR", "Voice Note Too Large", "Voice note exceeds max 96 KB limit.", session.uuid);
            return;
        }

        String noteId = "vn_" + UUID.randomUUID().toString().replace("-", "").substring(0, 16);
        long now = System.currentTimeMillis();
        if (!persistence.saveVoiceNote(noteId, audioB64, durationMs, now)) {
            sendToast(session.channel, "ERROR", "Voice Note Failed", "Could not store voice note on Relay.", session.uuid);
            return;
        }

        String cardText = "[VOICENOTE]|" + noteId + "|" + durationMs;
        RelayPersistence.StoredConversation conv;
        RelayPersistence.StoredMessage stored;
        synchronized (persistence) {
            RelayPersistence.RelayStateData data = persistence.data();
            if (convId.isEmpty()) {
                if (targetUuid == null || targetUuid.equals(session.uuid)) {
                    return;
                }
                String aKey = session.uuid.toString();
                String tKey = targetUuid.toString();
                if (setFor(data.blocked, tKey).contains(aKey) || setFor(data.blocked, aKey).contains(tKey)) {
                    sendToast(session.channel, "ERROR", "Message Blocked", "Cannot message this user.", targetUuid);
                    return;
                }
                convId = dmConversationId(session.uuid, targetUuid);
                conv = data.conversations.computeIfAbsent(convId, id -> {
                    RelayPersistence.StoredConversation c = new RelayPersistence.StoredConversation();
                    c.conversationId = id;
                    c.group = false;
                    c.title = "";
                    c.memberUuids.add(aKey);
                    c.memberUuids.add(tKey);
                    return c;
                });
            } else {
                conv = data.conversations.get(convId);
                if (conv == null || !conv.memberUuids.contains(session.uuid.toString())) {
                    return;
                }
            }

            stored = new RelayPersistence.StoredMessage();
            stored.messageId = UUID.randomUUID().toString();
            stored.conversationId = conv.conversationId;
            stored.senderUuid = session.uuid.toString();
            stored.senderName = session.username;
            stored.timestampMs = now;
            stored.text = cardText;
            stored.photoName = "";
            stored.photoB64 = "";

            conv.messages.add(stored);
            while (conv.messages.size() > 80) {
                conv.messages.remove(0);
            }
            conv.updatedAtMs = now;
            persistence.save();
        }

        int secs = Math.max(1, (durationMs + 500) / 1000);
        String durLabel = "0:" + (secs < 10 ? "0" : "") + secs;

        for (String memberStr : conv.memberUuids) {
            UUID memberId = parseUuidOrNull(memberStr);
            if (memberId == null) continue;
            ClientSession memberSess = sessionsByUuid.get(memberId);
            if (memberSess != null) {
                JsonObject pkt = new JsonObject();
                pkt.addProperty("type", "chat_message");
                pkt.addProperty("conversationId", conv.conversationId);
                pkt.addProperty("title", resolveConversationTitleFor(conv, memberId));
                pkt.addProperty("group", conv.group);
                pkt.add("message", serializeMessage(stored));
                pkt.addProperty("voiceNoteId", noteId);
                pkt.addProperty("voiceAudioB64", audioB64);
                safeSend(memberSess.channel, pkt);

                if (!memberId.equals(session.uuid)) {
                    sendToast(memberSess.channel, "MESSAGE", session.username, "Voice note (" + durLabel + ")", session.uuid);
                }
            }
        }
    }

    private void handleFetchVoiceNote(ClientSession session, JsonObject msg) {
        String noteId = str(msg, "noteId").trim();
        long minCreatedAt = System.currentTimeMillis() - VOICE_NOTE_TTL_MS;
        RelayPersistence.StoredVoiceNote note = persistence.loadVoiceNote(noteId, minCreatedAt);

        JsonObject resp = new JsonObject();
        resp.addProperty("type", "voice_note_data");
        resp.addProperty("noteId", noteId);
        if (note != null && note.payloadB64() != null && !note.payloadB64().isEmpty()) {
            resp.addProperty("found", true);
            resp.addProperty("durationMs", note.durationMs());
            resp.addProperty("audioB64", note.payloadB64());
            resp.addProperty("message", "OK");
        } else {
            resp.addProperty("found", false);
            resp.addProperty("durationMs", 0);
            resp.addProperty("audioB64", "");
            resp.addProperty("message", "Voice note expired (deleted after 48h).");
        }
        safeSend(session.channel, resp);
    }

    private void handleCreateGroup(ClientSession session, JsonObject msg) {
        String name = str(msg, "groupName").trim();
        if (name.isEmpty()) name = session.username + "'s Group";
        if (name.length() > 32) name = name.substring(0, 32);

        Set<String> members = new LinkedHashSet<>();
        members.add(session.uuid.toString());
        if (msg.has("memberUuids") && msg.get("memberUuids").isJsonArray()) {
            for (JsonElement el : msg.getAsJsonArray("memberUuids")) {
                UUID u = parseUuidOrNull(el.getAsString());
                if (u != null) members.add(u.toString());
            }
        }
        if (members.size() < 2) {
            sendToast(session.channel, "ERROR", "Group Chat", "Select at least 1 friend.", session.uuid);
            return;
        }

        RelayPersistence.StoredConversation conv = new RelayPersistence.StoredConversation();
        conv.conversationId = "grp:" + UUID.randomUUID().toString().substring(0, 12);
        conv.title = name;
        conv.group = true;
        conv.memberUuids = new ArrayList<>(members);
        conv.updatedAtMs = System.currentTimeMillis();

        synchronized (persistence) {
            persistence.data().conversations.put(conv.conversationId, conv);
            persistence.save();
        }

        for (String mStr : conv.memberUuids) {
            UUID mId = parseUuidOrNull(mStr);
            if (mId != null) {
                ClientSession ms = sessionsByUuid.get(mId);
                if (ms != null) {
                    sendConversationsSync(ms);
                    if (!mId.equals(session.uuid)) {
                        sendToast(ms.channel, "MESSAGE", "New Group: " + name, session.username + " added you", session.uuid);
                    }
                }
            }
        }
    }

    private void handleCallAction(ClientSession session, JsonObject msg) {
        String action = str(msg, "action").toUpperCase(Locale.ROOT);
        UUID targetUuid = parseUuidOrNull(str(msg, "targetUuid"));
        boolean flag = msg.has("flag") && msg.get("flag").getAsBoolean();
        UUID actor = session.uuid;

        switch (action) {
            case "DIAL_VOICE", "DIAL_FACETIME" -> {
                boolean wantVideo = "DIAL_FACETIME".equals(action) || flag;
                if (targetUuid == null || targetUuid.equals(actor)) return;
                ClientSession callee = sessionsByUuid.get(targetUuid);
                if (callee == null) {
                    sendToast(session.channel, "ERROR", "Call Failed", "Friend is currently offline.", targetUuid);
                    return;
                }
                if (callsByPlayer.containsKey(actor) || callsByPlayer.containsKey(targetUuid)) {
                    sendToast(session.channel, "ERROR", "Line Busy", callee.username + " is in another call.", targetUuid);
                    return;
                }
                CallSession call = new CallSession(UUID.randomUUID().toString().substring(0, 10), actor, targetUuid, wantVideo);
                callsByPlayer.put(actor, call);
                callsByPlayer.put(targetUuid, call);
                pushCallStateBoth(call);
                sendToast(callee.channel, "CALL", wantVideo ? "Incoming FaceTime" : "Incoming Call", session.username + " is calling...", actor);
            }
            case "ACCEPT" -> {
                CallSession call = callsByPlayer.get(actor);
                if (call == null || !call.callee.equals(actor) || !"RINGING".equals(call.state)) return;
                call.state = call.videoRequested ? "ACTIVE_FACETIME" : "ACTIVE_VOICE";
                call.startedAtMs = System.currentTimeMillis();
                pushCallStateBoth(call);
            }
            case "DECLINE" -> {
                CallSession call = callsByPlayer.get(actor);
                if (call == null) return;
                endCall(call, true);
            }
            case "REQUEST_FACETIME" -> {
                CallSession call = callsByPlayer.get(actor);
                if (call == null || !"ACTIVE_VOICE".equals(call.state)) return;
                call.state = "FACETIME_REQUESTED";
                call.faceTimeRequester = actor;
                pushCallStateBoth(call);
                ClientSession peer = sessionsByUuid.get(call.peerOf(actor));
                if (peer != null) {
                    sendToast(peer.channel, "CALL", "FaceTime Request", session.username + " wants to enable video", actor);
                }
            }
            case "ACCEPT_FACETIME" -> {
                CallSession call = callsByPlayer.get(actor);
                if (call == null || !"FACETIME_REQUESTED".equals(call.state)) return;
                call.state = "ACTIVE_FACETIME";
                call.callerVideo = true;
                call.calleeVideo = true;
                pushCallStateBoth(call);
            }
            case "DECLINE_FACETIME" -> {
                CallSession call = callsByPlayer.get(actor);
                if (call == null || !"FACETIME_REQUESTED".equals(call.state)) return;
                call.state = "ACTIVE_VOICE";
                call.faceTimeRequester = null;
                pushCallStateBoth(call);
            }
            case "SET_MUTE" -> {
                CallSession call = callsByPlayer.get(actor);
                if (call == null) return;
                if (call.caller.equals(actor)) call.callerMuted = flag;
                else call.calleeMuted = flag;
                pushCallStateBoth(call);
            }
            case "SET_VIDEO_ENABLED" -> {
                CallSession call = callsByPlayer.get(actor);
                if (call == null) return;
                if (call.caller.equals(actor)) call.callerVideo = flag;
                else call.calleeVideo = flag;
                pushCallStateBoth(call);
            }
            case "HANGUP" -> {
                CallSession call = callsByPlayer.get(actor);
                if (call == null) return;
                endCall(call, "RINGING".equals(call.state));
            }
            default -> {
            }
        }
    }

    private void handleVoiceAudio(ClientSession session, JsonObject msg) {
        CallSession call = callsByPlayer.get(session.uuid);
        if (call == null) return;
        if (!"ACTIVE_VOICE".equals(call.state) && !"ACTIVE_FACETIME".equals(call.state) && !"FACETIME_REQUESTED".equals(call.state)) {
            return;
        }
        String callId = str(msg, "callId");
        if (!call.callId.equals(callId)) return;
        String dataB64 = str(msg, "dataB64");
        if (dataB64.isEmpty() || dataB64.length() > MAX_VOICE_B64_CHARS) return;

        ClientSession peer = sessionsByUuid.get(call.peerOf(session.uuid));
        if (peer == null) return;

        JsonObject relay = new JsonObject();
        relay.addProperty("type", "voice_audio");
        relay.addProperty("callId", call.callId);
        relay.addProperty("senderUuid", session.uuid.toString());
        relay.addProperty("seq", msg.has("seq") ? msg.get("seq").getAsInt() : 0);
        relay.addProperty("codec", str(msg, "codec").isEmpty() ? "ima_adpcm" : str(msg, "codec"));
        relay.addProperty("dataB64", dataB64);
        safeSend(peer.channel, relay);
    }

    private void handleVideoFrame(ClientSession session, JsonObject msg) {
        CallSession call = callsByPlayer.get(session.uuid);
        if (call == null || !"ACTIVE_FACETIME".equals(call.state)) {
            return;
        }
        String callId = str(msg, "callId");
        if (!call.callId.equals(callId)) return;
        String dataB64 = str(msg, "dataB64");
        if (dataB64.isEmpty() || dataB64.length() > config.maxFrameBase64Chars()) return;

        ClientSession peer = sessionsByUuid.get(call.peerOf(session.uuid));
        if (peer == null) return;

        JsonObject relay = new JsonObject();
        relay.addProperty("type", "video_frame");
        relay.addProperty("callId", call.callId);
        relay.addProperty("senderUuid", session.uuid.toString());
        relay.addProperty("seq", msg.has("seq") ? msg.get("seq").getAsInt() : 0);
        relay.addProperty("dataB64", dataB64);
        safeSend(peer.channel, relay);
    }

    private void handleP2pSignalForward(ClientSession session, String type, JsonObject msg) {
        CallSession call = callsByPlayer.get(session.uuid);
        if (call == null || "RINGING".equals(call.state)) {
            return;
        }
        String callId = str(msg, "callId");
        if (!call.callId.equals(callId)) {
            return;
        }
        ClientSession peer = sessionsByUuid.get(call.peerOf(session.uuid));
        if (peer == null) {
            return;
        }

        JsonObject fwd = new JsonObject();
        fwd.addProperty("type", type);
        fwd.addProperty("callId", call.callId);
        fwd.addProperty("fromUuid", session.uuid.toString());

        switch (type) {
            case "p2p_offer" -> {
                boolean enabled = msg.has("p2pEnabled") && msg.get("p2pEnabled").getAsBoolean();
                boolean initiator = msg.has("initiator") && msg.get("initiator").getAsBoolean();
                String keyB64 = trimMax(str(msg, "keyB64").trim(), 96);
                fwd.addProperty("p2pEnabled", enabled);
                fwd.addProperty("initiator", initiator);
                if (!keyB64.isEmpty()) {
                    fwd.addProperty("keyB64", keyB64);
                }
            }
            case "p2p_candidate" -> {
                String ip = trimMax(str(msg, "ip").trim(), 64);
                int port = msg.has("port") ? msg.get("port").getAsInt() : 0;
                String localIp = trimMax(str(msg, "localIp").trim(), 64);
                int localPort = msg.has("localPort") ? msg.get("localPort").getAsInt() : 0;
                if (port > 0 && port <= 65535 && !ip.isEmpty()) {
                    fwd.addProperty("ip", ip);
                    fwd.addProperty("port", port);
                }
                if (localPort > 0 && localPort <= 65535 && !localIp.isEmpty()) {
                    fwd.addProperty("localIp", localIp);
                    fwd.addProperty("localPort", localPort);
                }
            }
            case "p2p_ready" -> {
                boolean ready = msg.has("ready") && msg.get("ready").getAsBoolean();
                fwd.addProperty("ready", ready);
            }
            default -> {
                return;
            }
        }
        safeSend(peer.channel, fwd);
    }

    private void cleanupCallsOnDisconnect(UUID playerUuid) {
        CallSession call = callsByPlayer.get(playerUuid);
        if (call != null) {
            endCall(call, "RINGING".equals(call.state));
        }
    }

    private void endCall(CallSession call, boolean missed) {
        callsByPlayer.remove(call.caller, call);
        callsByPlayer.remove(call.callee, call);

        int durSec = call.startedAtMs > 0 ? (int) Math.max(0L, (System.currentTimeMillis() - call.startedAtMs) / 1000L) : 0;
        synchronized (persistence) {
            recordCallHistory(call.caller, call.callee, call.videoRequested, true, missed, durSec);
            recordCallHistory(call.callee, call.caller, call.videoRequested, false, missed, durSec);
            persistence.save();
        }

        ClientSession c1 = sessionsByUuid.get(call.caller);
        if (c1 != null) sendCallState(c1, null);
        ClientSession c2 = sessionsByUuid.get(call.callee);
        if (c2 != null) sendCallState(c2, null);
    }

    private void recordCallHistory(UUID owner, UUID peer, boolean video, boolean outgoing, boolean missed, int durSec) {
        List<RelayPersistence.StoredCallRecord> list = persistence.data().callRecents
            .computeIfAbsent(owner.toString(), k -> new ArrayList<>());
        RelayPersistence.StoredCallRecord rec = new RelayPersistence.StoredCallRecord();
        rec.peerUuid = peer.toString();
        rec.peerName = usernameFor(peer.toString());
        rec.videoCall = video;
        rec.outgoing = outgoing;
        rec.missed = missed;
        rec.startedAtMs = System.currentTimeMillis();
        rec.durationSeconds = durSec;
        list.add(0, rec);
        while (list.size() > 25) {
            list.remove(list.size() - 1);
        }
    }

    private void pushCallStateBoth(CallSession call) {
        ClientSession c1 = sessionsByUuid.get(call.caller);
        if (c1 != null) sendCallState(c1, call);
        ClientSession c2 = sessionsByUuid.get(call.callee);
        if (c2 != null) sendCallState(c2, call);
    }

    private void sendCallState(ClientSession session, CallSession call) {
        JsonObject pkt = new JsonObject();
        pkt.addProperty("type", "call_state");

        JsonObject active = new JsonObject();
        if (call == null) {
            active.addProperty("callId", "");
            active.addProperty("state", "IDLE");
            active.addProperty("peerUuid", new UUID(0L, 0L).toString());
            active.addProperty("peerName", "");
            active.addProperty("videoRequested", false);
            active.addProperty("startedAtMs", 0L);
            active.addProperty("localMuted", false);
            active.addProperty("peerMuted", false);
            active.addProperty("peerVideoEnabled", false);
        } else {
            boolean isCaller = call.caller.equals(session.uuid);
            UUID peerId = call.peerOf(session.uuid);
            String mappedState;
            if ("RINGING".equals(call.state)) {
                mappedState = isCaller ? "RINGING_OUTGOING" : "RINGING_INCOMING";
            } else if ("FACETIME_REQUESTED".equals(call.state)) {
                mappedState = session.uuid.equals(call.faceTimeRequester)
                    ? "FACETIME_REQUESTED_OUTGOING"
                    : "FACETIME_REQUESTED_INCOMING";
            } else {
                mappedState = call.state;
            }
            active.addProperty("callId", call.callId);
            active.addProperty("state", mappedState);
            active.addProperty("peerUuid", peerId.toString());
            active.addProperty("peerName", usernameFor(peerId.toString()));
            active.addProperty("videoRequested", call.videoRequested);
            active.addProperty("startedAtMs", call.startedAtMs);
            active.addProperty("localMuted", isCaller ? call.callerMuted : call.calleeMuted);
            active.addProperty("peerMuted", isCaller ? call.calleeMuted : call.callerMuted);
            active.addProperty("peerVideoEnabled", isCaller ? call.calleeVideo : call.callerVideo);
        }
        pkt.add("active", active);

        JsonArray recents = new JsonArray();
        synchronized (persistence) {
            List<RelayPersistence.StoredCallRecord> list = persistence.data().callRecents.get(session.uuid.toString());
            if (list != null) {
                for (RelayPersistence.StoredCallRecord r : list) {
                    JsonObject ro = new JsonObject();
                    ro.addProperty("peerUuid", r.peerUuid);
                    ro.addProperty("peerName", r.peerName);
                    ro.addProperty("videoCall", r.videoCall);
                    ro.addProperty("outgoing", r.outgoing);
                    ro.addProperty("missed", r.missed);
                    ro.addProperty("startedAtMs", r.startedAtMs);
                    ro.addProperty("durationSeconds", r.durationSeconds);
                    recents.add(ro);
                }
            }
        }
        pkt.add("recents", recents);
        safeSend(session.channel, pkt);
    }

    private ClientSession findOnlineTargetSession(UUID targetUuid, String targetUsername) {
        if (targetUuid != null) {
            ClientSession byUuid = sessionsByUuid.get(targetUuid);
            if (byUuid != null) {
                return byUuid;
            }
        }
        if (targetUsername != null && !targetUsername.isBlank()) {
            String wanted = targetUsername.trim();
            for (ClientSession s : sessionsByUuid.values()) {
                if (s != null && s.username != null && s.username.equalsIgnoreCase(wanted)) {
                    return s;
                }
            }
        }
        return null;
    }

    private void handleGameInvite(ClientSession sender, JsonObject msg, String forcedAction) {
        String action = forcedAction != null ? forcedAction : str(msg, "action").toUpperCase(Locale.ROOT);
        if (action.isEmpty()) action = "INVITE";
        String rawGame = str(msg, "gameId");
        if (rawGame.isEmpty()) rawGame = str(msg, "gameType");
        String gameId = sanitizeGameId(rawGame);
        String rawMatch = str(msg, "matchId");
        if (rawMatch.isEmpty()) rawMatch = str(msg, "sessionId");
        String matchId = sanitizeMatchId(rawMatch);
        UUID targetUuid = parseUuidOrNull(str(msg, "targetUuid"));
        String targetUsername = str(msg, "targetUsername").trim();

        // 1. Resolve online socket FIRST: UUID match -> fallback to case-insensitive username among connected sockets
        ClientSession target = findOnlineTargetSession(targetUuid, targetUsername);
        if (target != null) {
            targetUuid = target.uuid;
        }
        if (targetUuid == null && !targetUsername.isEmpty()) {
            synchronized (persistence) {
                RelayPersistence.AccountRecord acc = findAccountByUsernameIgnoreCase(targetUsername);
                targetUuid = acc != null ? parseUuidOrNull(acc.uuid) : null;
            }
        }

        if (gameId.isEmpty() || (targetUuid == null && target == null)) {
            String reason = gameId.isEmpty() ? "Missing gameId." : "Target player '" + targetUsername + "' not found.";
            System.out.println("[VoxPhone Relay] GAME_INVITE rejected (" + action + ") from " + sender.username
                + " reason=" + reason + " raw=" + msg);
            sendGameInviteAck(sender, false, action, gameId, matchId, targetUsername, reason);
            return;
        }
        if (targetUuid != null && targetUuid.equals(sender.uuid)) {
            System.out.println("[VoxPhone Relay] GAME_INVITE rejected self-invite from " + sender.username);
            sendGameInviteAck(sender, false, action, gameId, matchId, targetUsername, "You cannot invite yourself.");
            return;
        }
        if (matchId.isEmpty()) {
            matchId = UUID.randomUUID().toString().substring(0, 12);
        }

        synchronized (persistence) {
            RelayPersistence.RelayStateData data = persistence.data();
            String sKey = sender.uuid.toString();
            String tKey = targetUuid.toString();
            if (setFor(data.blocked, tKey).contains(sKey) || setFor(data.blocked, sKey).contains(tKey)) {
                System.out.println("[VoxPhone Relay] GAME_INVITE blocked: " + sender.username + " -> " + tKey);
                sendGameInviteAck(sender, false, action, gameId, matchId, targetUsername, "Cannot invite blocked user.");
                return;
            }
        }

        if (target == null) {
            target = findOnlineTargetSession(targetUuid, targetUsername);
        }
        if (target == null) {
            String who = targetUsername.isEmpty() ? targetUuid.toString() : targetUsername;
            System.out.println("[VoxPhone Relay] GAME_" + action + " target offline: "
                + sender.username + " -> " + who + " (game=" + gameId + ", onlineUsers=" + sessionsByUuid.size() + ")");
            sendGameInviteAck(sender, false, action, gameId, matchId, who, "Target player '" + who + "' is offline.");
            return;
        }

        JsonObject fwd = new JsonObject();
        fwd.addProperty("type", "game_invite");
        fwd.addProperty("action", action);
        fwd.addProperty("gameId", gameId);
        fwd.addProperty("gameType", gameId);
        fwd.addProperty("matchId", matchId);
        fwd.addProperty("sessionId", matchId);
        fwd.addProperty("fromUuid", sender.uuid.toString());
        fwd.addProperty("fromUsername", sender.username);
        safeSend(target.channel, fwd);

        System.out.println("[VoxPhone Relay] GAME_" + action + " delivered: "
            + sender.username + " -> " + target.username + " (game=" + gameId + ", match=" + matchId + ")");

        String okMsg = switch (action) {
            case "INVITE" -> "Invite delivered to " + target.username + "!";
            case "ACCEPT" -> "Accepted match with " + target.username + ".";
            case "DECLINE" -> "Declined invite from " + target.username + ".";
            case "CANCEL" -> "Cancelled invite to " + target.username + ".";
            case "LEAVE" -> "Left match with " + target.username + ".";
            default -> "Delivered to " + target.username + ".";
        };
        sendGameInviteAck(sender, true, action, gameId, matchId, target.username, okMsg);
    }

    private void handleGamePayloadForward(ClientSession sender, JsonObject msg, String type, String payloadKey) {
        String rawGame = str(msg, "gameId");
        if (rawGame.isEmpty()) rawGame = str(msg, "gameType");
        String gameId = sanitizeGameId(rawGame);
        String rawMatch = str(msg, "matchId");
        if (rawMatch.isEmpty()) rawMatch = str(msg, "sessionId");
        String matchId = sanitizeMatchId(rawMatch);
        UUID targetUuid = parseUuidOrNull(str(msg, "targetUuid"));
        String targetUsername = str(msg, "targetUsername").trim();
        ClientSession target = findOnlineTargetSession(targetUuid, targetUsername);
        if (gameId.isEmpty() || matchId.isEmpty() || target == null || target.uuid.equals(sender.uuid)) {
            System.out.println("[VoxPhone Relay] " + type.toUpperCase(Locale.ROOT) + " dropped: sender=" + sender.username
                + " game=" + gameId + " match=" + matchId + " targetOnline=" + (target != null));
            return;
        }
        JsonElement payload = msg.get(payloadKey);
        if (payload == null || !payload.isJsonObject()) {
            return;
        }
        if (GSON.toJson(payload).length() > 16_384) {
            return;
        }
        JsonObject fwd = new JsonObject();
        fwd.addProperty("type", type);
        fwd.addProperty("gameId", gameId);
        fwd.addProperty("gameType", gameId);
        fwd.addProperty("matchId", matchId);
        fwd.addProperty("sessionId", matchId);
        fwd.addProperty("fromUuid", sender.uuid.toString());
        fwd.addProperty("fromUsername", sender.username);
        fwd.add(payloadKey, payload);
        safeSend(target.channel, fwd);
        System.out.println("[VoxPhone Relay] " + type.toUpperCase(Locale.ROOT) + " routed: "
            + sender.username + " -> " + target.username + " (game=" + gameId + ", match=" + matchId + ")");
    }

    private void sendGameAck(ClientSession session, boolean ok, String message) {
        sendGameInviteAck(session, ok, "", "", "", "", message);
    }

    private void sendGameInviteAck(
        ClientSession session,
        boolean ok,
        String action,
        String gameId,
        String matchId,
        String targetUsername,
        String message
    ) {
        JsonObject ack = new JsonObject();
        ack.addProperty("type", "game_invite_ack");
        ack.addProperty("ok", ok);
        ack.addProperty("action", action == null ? "" : action);
        ack.addProperty("gameId", gameId == null ? "" : gameId);
        ack.addProperty("matchId", matchId == null ? "" : matchId);
        ack.addProperty("targetUsername", targetUsername == null ? "" : targetUsername);
        ack.addProperty("message", message == null ? "" : message);
        safeSend(session.channel, ack);
    }

    private static String sanitizeGameId(String raw) {
        if (raw == null) return "";
        String cleaned = raw.trim().toLowerCase(Locale.ROOT).replaceAll("[^a-z0-9_-]", "");
        return cleaned.length() > 24 ? cleaned.substring(0, 24) : cleaned;
    }

    private static String sanitizeMatchId(String raw) {
        if (raw == null) return "";
        String cleaned = raw.trim().replaceAll("[^A-Za-z0-9_-]", "");
        return cleaned.length() > 36 ? cleaned.substring(0, 36) : cleaned;
    }

    private void handleWaypointShare(ClientSession sender, JsonObject msg) {
        UUID targetUuid = parseUuidOrNull(str(msg, "targetUuid"));
        String targetUsername = str(msg, "targetUsername").trim();
        String name = str(msg, "name").trim().replace("|", " ");
        if (name.isEmpty()) name = "Waypoint";
        if (name.length() > 36) name = name.substring(0, 36);
        int x = msg.has("x") ? msg.get("x").getAsInt() : 0;
        int y = msg.has("y") ? msg.get("y").getAsInt() : 64;
        int z = msg.has("z") ? msg.get("z").getAsInt() : 0;
        String dim = str(msg, "dimension").trim();
        if (dim.isEmpty()) dim = "minecraft:overworld";
        if (dim.length() > 48) dim = dim.substring(0, 48);
        int colorRgb = (msg.has("colorRgb") ? msg.get("colorRgb").getAsInt() : 0x3A98FF) & 0xFFFFFF;

        ClientSession target = findOnlineTargetSession(targetUuid, targetUsername);
        if (target != null) targetUuid = target.uuid;
        if (targetUuid == null && !targetUsername.isEmpty()) {
            synchronized (persistence) {
                RelayPersistence.AccountRecord acc = findAccountByUsernameIgnoreCase(targetUsername);
                targetUuid = acc != null ? parseUuidOrNull(acc.uuid) : null;
            }
        }
        if (targetUuid == null || targetUuid.equals(sender.uuid)) {
            sendSimpleAck(sender, "waypoint_ack", false, "Friend not found.");
            return;
        }

        String convId;
        RelayPersistence.StoredConversation conv;
        RelayPersistence.StoredMessage stored;
        String cardText = String.format(Locale.ROOT, "[WAYPOINT]|%s|%d|%d|%d|%s|%06X", name, x, y, z, dim, colorRgb);
        synchronized (persistence) {
            RelayPersistence.RelayStateData data = persistence.data();
            String sKey = sender.uuid.toString();
            String tKey = targetUuid.toString();
            if (setFor(data.blocked, tKey).contains(sKey) || setFor(data.blocked, sKey).contains(tKey)) {
                sendSimpleAck(sender, "waypoint_ack", false, "Cannot share waypoint with blocked user.");
                return;
            }
            convId = dmConversationId(sender.uuid, targetUuid);
            conv = data.conversations.computeIfAbsent(convId, id -> {
                RelayPersistence.StoredConversation c = new RelayPersistence.StoredConversation();
                c.conversationId = id;
                c.group = false;
                c.title = "";
                c.memberUuids.add(sKey);
                c.memberUuids.add(tKey);
                return c;
            });
            stored = new RelayPersistence.StoredMessage();
            stored.messageId = UUID.randomUUID().toString();
            stored.conversationId = convId;
            stored.senderUuid = sKey;
            stored.senderName = sender.username;
            stored.timestampMs = System.currentTimeMillis();
            stored.text = cardText;
            stored.photoName = "";
            stored.photoB64 = "";
            conv.messages.add(stored);
            if (conv.messages.size() > 80) conv.messages.subList(0, conv.messages.size() - 80).clear();
            conv.updatedAtMs = stored.timestampMs;
            persistence.save();
        }

        JsonObject msgJson = serializeMessage(stored);
        for (String memberStr : conv.memberUuids) {
            UUID mId = parseUuidOrNull(memberStr);
            if (mId == null) continue;
            ClientSession mSess = sessionsByUuid.get(mId);
            if (mSess != null) {
                JsonObject pkt = new JsonObject();
                pkt.addProperty("type", "chat_message");
                pkt.addProperty("conversationId", convId);
                pkt.add("message", msgJson);
                safeSend(mSess.channel, pkt);
                sendConversationsSync(mSess);
            }
        }

        if (target != null) {
            JsonObject wp = new JsonObject();
            wp.addProperty("type", "waypoint_share");
            wp.addProperty("fromUuid", sender.uuid.toString());
            wp.addProperty("fromUsername", sender.username);
            wp.addProperty("name", name);
            wp.addProperty("x", x);
            wp.addProperty("y", y);
            wp.addProperty("z", z);
            wp.addProperty("dimension", dim);
            wp.addProperty("colorRgb", colorRgb);
            safeSend(target.channel, wp);
        }

        String displayTarget = target != null ? target.username : (targetUsername.isEmpty() ? "friend" : targetUsername);
        System.out.println("[VoxPhone Relay] WAYPOINT_SHARE: " + sender.username + " -> " + displayTarget + " (" + name + ")");
        sendSimpleAck(sender, "waypoint_ack", true, "Shared '" + name + "' with " + displayTarget + "!");
    }

    private void handleTodoAction(ClientSession sender, JsonObject msg) {
        String action = str(msg, "action").toUpperCase(Locale.ROOT);
        String selfKey = sender.uuid.toString();
        Set<String> affectedMembers = new LinkedHashSet<>();
        affectedMembers.add(selfKey);

        synchronized (persistence) {
            RelayPersistence.RelayStateData data = persistence.data();
            if (data.todoBoards == null) data.todoBoards = new LinkedHashMap<>();

            switch (action) {
                case "CREATE_BOARD" -> {
                    String title = str(msg, "title").trim();
                    if (title.isEmpty()) title = "Shared Tasks";
                    if (title.length() > 36) title = title.substring(0, 36);
                    RelayPersistence.StoredTodoBoard board = new RelayPersistence.StoredTodoBoard();
                    board.boardId = "todo_" + UUID.randomUUID().toString().substring(0, 10);
                    board.title = title;
                    board.updatedAtMs = System.currentTimeMillis();
                    Set<String> members = new LinkedHashSet<>();
                    members.add(selfKey);
                    if (msg.has("memberUuids") && msg.get("memberUuids").isJsonArray()) {
                        for (JsonElement el : msg.getAsJsonArray("memberUuids")) {
                            UUID u = parseUuidOrNull(el.getAsString());
                            if (u != null && !u.equals(sender.uuid)) {
                                String uk = u.toString();
                                if (!setFor(data.blocked, uk).contains(selfKey) && !setFor(data.blocked, selfKey).contains(uk)) {
                                    members.add(uk);
                                }
                            }
                        }
                    }
                    board.memberUuids.addAll(members);
                    data.todoBoards.put(board.boardId, board);
                    affectedMembers.addAll(members);
                    persistence.save();
                    sendSimpleAck(sender, "todo_ack", true, "Created '" + title + "'");
                }
                case "ADD_ITEM" -> {
                    String boardId = str(msg, "boardId").trim();
                    String text = str(msg, "text").trim();
                    if (text.length() > 100) text = text.substring(0, 100);
                    RelayPersistence.StoredTodoBoard board = data.todoBoards.get(boardId);
                    if (board == null || !board.memberUuids.contains(selfKey) || text.isEmpty()) {
                        sendSimpleAck(sender, "todo_ack", false, "Cannot add item.");
                        return;
                    }
                    if (board.items.size() >= 80) {
                        sendSimpleAck(sender, "todo_ack", false, "Board limit (80 items) reached.");
                        return;
                    }
                    RelayPersistence.StoredTodoItem item = new RelayPersistence.StoredTodoItem();
                    item.itemId = UUID.randomUUID().toString().substring(0, 10);
                    item.text = text;
                    item.done = false;
                    item.authorName = sender.username;
                    item.updatedAtMs = System.currentTimeMillis();
                    board.items.add(item);
                    board.updatedAtMs = item.updatedAtMs;
                    affectedMembers.addAll(board.memberUuids);
                    persistence.save();
                }
                case "TOGGLE_ITEM" -> {
                    String boardId = str(msg, "boardId").trim();
                    String itemId = str(msg, "itemId").trim();
                    RelayPersistence.StoredTodoBoard board = data.todoBoards.get(boardId);
                    if (board == null || !board.memberUuids.contains(selfKey)) return;
                    for (RelayPersistence.StoredTodoItem it : board.items) {
                        if (itemId.equals(it.itemId)) {
                            it.done = !it.done;
                            it.updatedAtMs = System.currentTimeMillis();
                            board.updatedAtMs = it.updatedAtMs;
                            affectedMembers.addAll(board.memberUuids);
                            persistence.save();
                            break;
                        }
                    }
                }
                case "DELETE_ITEM" -> {
                    String boardId = str(msg, "boardId").trim();
                    String itemId = str(msg, "itemId").trim();
                    RelayPersistence.StoredTodoBoard board = data.todoBoards.get(boardId);
                    if (board == null || !board.memberUuids.contains(selfKey)) return;
                    if (board.items.removeIf(it -> itemId.equals(it.itemId))) {
                        board.updatedAtMs = System.currentTimeMillis();
                        affectedMembers.addAll(board.memberUuids);
                        persistence.save();
                    }
                }
                case "LEAVE_BOARD" -> {
                    String boardId = str(msg, "boardId").trim();
                    RelayPersistence.StoredTodoBoard board = data.todoBoards.get(boardId);
                    if (board == null || !board.memberUuids.contains(selfKey)) return;
                    affectedMembers.addAll(board.memberUuids);
                    board.memberUuids.remove(selfKey);
                    if (board.memberUuids.isEmpty()) data.todoBoards.remove(boardId);
                    else board.updatedAtMs = System.currentTimeMillis();
                    persistence.save();
                }
                default -> { return; }
            }
        }

        for (String memberKey : affectedMembers) {
            UUID u = parseUuidOrNull(memberKey);
            ClientSession mSess = u != null ? sessionsByUuid.get(u) : null;
            if (mSess != null) sendTodoSync(mSess);
        }
    }

    private void sendTodoSync(ClientSession session) {
        JsonObject pkt = new JsonObject();
        pkt.addProperty("type", "todo_sync");
        JsonArray boardsArr = new JsonArray();
        String selfKey = session.uuid.toString();

        synchronized (persistence) {
            RelayPersistence.RelayStateData data = persistence.data();
            if (data.todoBoards != null) {
                List<RelayPersistence.StoredTodoBoard> mine = new ArrayList<>();
                for (RelayPersistence.StoredTodoBoard b : data.todoBoards.values()) {
                    if (b.memberUuids != null && b.memberUuids.contains(selfKey)) mine.add(b);
                }
                mine.sort((a, b) -> Long.compare(b.updatedAtMs, a.updatedAtMs));
                for (RelayPersistence.StoredTodoBoard b : mine) {
                    JsonObject bo = new JsonObject();
                    bo.addProperty("boardId", b.boardId);
                    bo.addProperty("title", b.title);
                    bo.addProperty("updatedAtMs", b.updatedAtMs);
                    JsonArray mems = new JsonArray();
                    for (String mk : b.memberUuids) {
                        JsonObject mo = new JsonObject();
                        mo.addProperty("uuid", mk);
                        mo.addProperty("username", usernameFor(mk));
                        mems.add(mo);
                    }
                    bo.add("members", mems);
                    JsonArray items = new JsonArray();
                    for (RelayPersistence.StoredTodoItem it : b.items) {
                        JsonObject io = new JsonObject();
                        io.addProperty("itemId", it.itemId);
                        io.addProperty("text", it.text);
                        io.addProperty("done", it.done);
                        io.addProperty("authorName", it.authorName == null ? "" : it.authorName);
                        io.addProperty("updatedAtMs", it.updatedAtMs);
                        items.add(io);
                    }
                    bo.add("items", items);
                    boardsArr.add(bo);
                }
            }
        }
        pkt.add("boards", boardsArr);
        safeSend(session.channel, pkt);
    }

    private void handleYtSyncInvite(ClientSession sender, JsonObject msg) {
        String action = str(msg, "action").toUpperCase(Locale.ROOT);
        if (action.isEmpty()) action = "INVITE";
        String sessionId = sanitizeMatchId(str(msg, "sessionId"));
        if (sessionId.isEmpty()) sessionId = UUID.randomUUID().toString().substring(0, 12);
        UUID targetUuid = parseUuidOrNull(str(msg, "targetUuid"));
        String targetUsername = str(msg, "targetUsername").trim();

        ClientSession target = findOnlineTargetSession(targetUuid, targetUsername);
        if (target == null || target.uuid.equals(sender.uuid)) {
            String who = targetUsername.isEmpty() ? "friend" : targetUsername;
            sendYtSyncAck(sender, false, action, sessionId, "Friend '" + who + "' is offline.");
            return;
        }
        synchronized (persistence) {
            RelayPersistence.RelayStateData data = persistence.data();
            String sKey = sender.uuid.toString();
            String tKey = target.uuid.toString();
            if (setFor(data.blocked, tKey).contains(sKey) || setFor(data.blocked, sKey).contains(tKey)) {
                sendYtSyncAck(sender, false, action, sessionId, "Cannot invite blocked user.");
                return;
            }
        }

        JsonObject fwd = new JsonObject();
        fwd.addProperty("type", "yt_sync_invite");
        fwd.addProperty("action", action);
        fwd.addProperty("sessionId", sessionId);
        fwd.addProperty("fromUuid", sender.uuid.toString());
        fwd.addProperty("fromUsername", sender.username);
        safeSend(target.channel, fwd);

        System.out.println("[VoxPhone Relay] YT_SYNC_" + action + ": " + sender.username + " -> " + target.username + " (" + sessionId + ")");
        String ackMsg = "INVITE".equals(action) ? ("Watch Together invite sent to " + target.username + "!") : "OK";
        sendYtSyncAck(sender, true, action, sessionId, ackMsg);
    }

    private void handleYtSyncState(ClientSession sender, JsonObject msg) {
        String sessionId = sanitizeMatchId(str(msg, "sessionId"));
        UUID targetUuid = parseUuidOrNull(str(msg, "targetUuid"));
        String targetUsername = str(msg, "targetUsername").trim();
        ClientSession target = findOnlineTargetSession(targetUuid, targetUsername);
        if (sessionId.isEmpty() || target == null || target.uuid.equals(sender.uuid)) return;
        String videoId = str(msg, "videoId").trim().replaceAll("[^A-Za-z0-9_-]", "");
        if (videoId.isEmpty() || videoId.length() > 20) return;
        double timestampSec = msg.has("timestampSec") ? Math.max(0.0, msg.get("timestampSec").getAsDouble()) : 0.0;
        boolean playing = msg.has("playing") && msg.get("playing").getAsBoolean();

        JsonObject fwd = new JsonObject();
        fwd.addProperty("type", "yt_sync_state");
        fwd.addProperty("sessionId", sessionId);
        fwd.addProperty("fromUuid", sender.uuid.toString());
        fwd.addProperty("fromUsername", sender.username);
        fwd.addProperty("videoId", videoId);
        fwd.addProperty("timestampSec", Math.round(timestampSec * 100.0) / 100.0);
        fwd.addProperty("playing", playing);
        safeSend(target.channel, fwd);
    }

    private void sendSimpleAck(ClientSession session, String type, boolean ok, String message) {
        JsonObject ack = new JsonObject();
        ack.addProperty("type", type);
        ack.addProperty("ok", ok);
        ack.addProperty("message", message == null ? "" : message);
        safeSend(session.channel, ack);
    }

    private void sendYtSyncAck(ClientSession session, boolean ok, String action, String sessionId, String message) {
        JsonObject ack = new JsonObject();
        ack.addProperty("type", "yt_sync_ack");
        ack.addProperty("ok", ok);
        ack.addProperty("action", action == null ? "" : action);
        ack.addProperty("sessionId", sessionId == null ? "" : sessionId);
        ack.addProperty("message", message == null ? "" : message);
        safeSend(session.channel, ack);
    }

    public static boolean isValidGifUrl(String raw) {
        if (raw == null) return false;
        String url = raw.trim();
        if (url.isEmpty() || url.length() > 512) return false;
        for (int i = 0; i < url.length(); i++) {
            char c = url.charAt(i);
            if (c <= 0x20 || c >= 0x7F || c == '|' || c == '"' || c == '<' || c == '>') return false;
        }
        if (url.startsWith("builtin://gif/")) {
            String slug = url.substring("builtin://gif/".length());
            return !slug.isEmpty() && slug.length() <= 24 && slug.matches("[a-z0-9_-]+");
        }
        try {
            URI uri = URI.create(url);
            if (!"https".equalsIgnoreCase(uri.getScheme())) return false;
            if (uri.getRawUserInfo() != null) return false;
            if (uri.getPort() != -1 && uri.getPort() != 443) return false;
            String host = uri.getHost();
            if (host == null) return false;
            return ALLOWED_GIF_HOSTS.contains(host.toLowerCase(Locale.ROOT));
        } catch (Exception ex) {
            return false;
        }
    }

    private void handleSendGif(ClientSession session, JsonObject msg) {
        String convId = str(msg, "conversationId").trim();
        UUID targetUuid = parseUuidOrNull(str(msg, "targetUuid"));
        String gifUrl = str(msg, "gifUrl").trim();
        String previewUrl = str(msg, "previewUrl").trim();
        int width = msg.has("width") ? Math.clamp(msg.get("width").getAsInt(), 32, 480) : 200;
        int height = msg.has("height") ? Math.clamp(msg.get("height").getAsInt(), 32, 480) : 150;

        if (!isValidGifUrl(gifUrl)) {
            sendToast(session.channel, "ERROR", "Invalid GIF URL", "Only HTTPS GIPHY/Tenor GIF URLs are allowed.", session.uuid);
            return;
        }
        if (!previewUrl.isEmpty() && !isValidGifUrl(previewUrl)) {
            previewUrl = gifUrl;
        }
        if (previewUrl.isEmpty()) {
            previewUrl = gifUrl;
        }

        String cardText = "[GIF]|" + gifUrl + "|" + width + "|" + height + "|" + previewUrl;
        RelayPersistence.StoredConversation conv;
        RelayPersistence.StoredMessage stored;
        long now = System.currentTimeMillis();
        synchronized (persistence) {
            RelayPersistence.RelayStateData data = persistence.data();
            if (convId.isEmpty()) {
                if (targetUuid == null || targetUuid.equals(session.uuid)) {
                    return;
                }
                String aKey = session.uuid.toString();
                String tKey = targetUuid.toString();
                if (setFor(data.blocked, tKey).contains(aKey) || setFor(data.blocked, aKey).contains(tKey)) {
                    sendToast(session.channel, "ERROR", "Message Blocked", "Cannot message this user.", targetUuid);
                    return;
                }
                convId = dmConversationId(session.uuid, targetUuid);
                conv = data.conversations.computeIfAbsent(convId, id -> {
                    RelayPersistence.StoredConversation c = new RelayPersistence.StoredConversation();
                    c.conversationId = id;
                    c.group = false;
                    c.title = "";
                    c.memberUuids.add(aKey);
                    c.memberUuids.add(tKey);
                    return c;
                });
            } else {
                conv = data.conversations.get(convId);
                if (conv == null || !conv.memberUuids.contains(session.uuid.toString())) {
                    return;
                }
            }

            stored = new RelayPersistence.StoredMessage();
            stored.messageId = UUID.randomUUID().toString();
            stored.conversationId = conv.conversationId;
            stored.senderUuid = session.uuid.toString();
            stored.senderName = session.username;
            stored.timestampMs = now;
            stored.text = cardText;
            stored.photoName = "";
            stored.photoB64 = "";

            conv.messages.add(stored);
            while (conv.messages.size() > 80) {
                conv.messages.remove(0);
            }
            conv.updatedAtMs = now;
            persistence.save();
        }

        for (String memberStr : conv.memberUuids) {
            UUID memberId = parseUuidOrNull(memberStr);
            if (memberId == null) continue;
            ClientSession memberSess = sessionsByUuid.get(memberId);
            if (memberSess != null) {
                JsonObject pkt = new JsonObject();
                pkt.addProperty("type", "chat_message");
                pkt.addProperty("conversationId", conv.conversationId);
                pkt.addProperty("title", resolveConversationTitleFor(conv, memberId));
                pkt.addProperty("group", conv.group);
                pkt.add("message", serializeMessage(stored));
                safeSend(memberSess.channel, pkt);

                if (!memberId.equals(session.uuid)) {
                    sendToast(memberSess.channel, "MESSAGE", session.username, "[GIF]", session.uuid);
                }
            }
        }
    }

    private void handleGifSearch(ClientSession session, JsonObject msg) {
        String rawQuery = str(msg, "query").trim();
        if (rawQuery.length() > 80) rawQuery = rawQuery.substring(0, 80);
        String query = rawQuery;
        int limit = msg.has("limit") ? Math.clamp(msg.get("limit").getAsInt(), 4, 16) : 14;

        String giphyKey = envTrim("GIPHY_API_KEY");
        String tenorKey = envTrim("TENOR_API_KEY");

        if (giphyKey.isEmpty() && tenorKey.isEmpty()) {
            JsonObject resp = new JsonObject();
            resp.addProperty("type", "gif_search_result");
            resp.addProperty("configured", false);
            resp.addProperty("provider", "none");
            resp.addProperty("query", query);
            resp.add("results", new JsonArray());
            resp.addProperty("message", "No GIPHY/Tenor API key set on Relay yet.");
            safeSend(session.channel, resp);
            return;
        }

        CompletableFuture.runAsync(() -> {
            try {
                JsonArray results;
                String provider;
                if (!giphyKey.isEmpty()) {
                    provider = "giphy";
                    results = fetchGiphySmall(giphyKey, query, limit);
                } else {
                    provider = "tenor";
                    results = fetchTenorSmall(tenorKey, query, limit);
                }
                JsonObject resp = new JsonObject();
                resp.addProperty("type", "gif_search_result");
                resp.addProperty("configured", true);
                resp.addProperty("provider", provider);
                resp.addProperty("query", query);
                resp.add("results", results);
                resp.addProperty("message", results.isEmpty() ? "No GIFs found." : "OK");
                safeSend(session.channel, resp);
            } catch (Exception ex) {
                System.err.println("[VoxPhone Relay] GIF search failed: " + ex.getMessage());
                sendGifSearchError(session, query, "GIF search temporarily unavailable.");
            }
        });
    }

    private static JsonArray fetchGiphySmall(String apiKey, String query, int limit) throws Exception {
        String encodedKey = URLEncoder.encode(apiKey, StandardCharsets.UTF_8);
        String endpoint = query.isEmpty()
            ? ("https://api.giphy.com/v1/gifs/trending?api_key=" + encodedKey + "&limit=" + limit + "&rating=pg-13")
            : ("https://api.giphy.com/v1/gifs/search?api_key=" + encodedKey + "&q=" + URLEncoder.encode(query, StandardCharsets.UTF_8) + "&limit=" + limit + "&rating=pg-13");

        HttpRequest req = HttpRequest.newBuilder(URI.create(endpoint))
            .timeout(Duration.ofSeconds(8))
            .header("Accept", "application/json")
            .GET()
            .build();
        HttpResponse<String> resp = GIF_HTTP.send(req, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        if (resp.statusCode() < 200 || resp.statusCode() >= 300) {
            throw new IllegalStateException("GIPHY HTTP " + resp.statusCode());
        }
        JsonObject root = JsonParser.parseString(resp.body()).getAsJsonObject();
        JsonArray out = new JsonArray();
        if (!root.has("data") || !root.get("data").isJsonArray()) return out;

        for (JsonElement el : root.getAsJsonArray("data")) {
            if (!el.isJsonObject()) continue;
            JsonObject item = el.getAsJsonObject();
            if (!item.has("images") || !item.get("images").isJsonObject()) continue;
            JsonObject imgs = item.getAsJsonObject("images");
            JsonObject small = imgs.has("fixed_width_small") && imgs.get("fixed_width_small").isJsonObject()
                ? imgs.getAsJsonObject("fixed_width_small")
                : (imgs.has("fixed_width") && imgs.get("fixed_width").isJsonObject() ? imgs.getAsJsonObject("fixed_width") : null);
            if (small == null) continue;
            String gifUrl = str(small, "url").trim();
            if (!isValidGifUrl(gifUrl)) continue;
            String previewUrl = gifUrl;
            if (imgs.has("fixed_width_small_still") && imgs.get("fixed_width_small_still").isJsonObject()) {
                String still = str(imgs.getAsJsonObject("fixed_width_small_still"), "url").trim();
                if (isValidGifUrl(still)) previewUrl = still;
            }
            int w = parsePositiveInt(str(small, "width"), 180);
            int h = parsePositiveInt(str(small, "height"), 135);
            JsonObject row = new JsonObject();
            row.addProperty("id", str(item, "id"));
            row.addProperty("title", trimMax(str(item, "title"), 40));
            row.addProperty("gifUrl", gifUrl);
            row.addProperty("previewUrl", previewUrl);
            row.addProperty("width", Math.clamp(w, 32, 480));
            row.addProperty("height", Math.clamp(h, 32, 480));
            out.add(row);
        }
        return out;
    }

    private static JsonArray fetchTenorSmall(String apiKey, String query, int limit) throws Exception {
        String encodedKey = URLEncoder.encode(apiKey, StandardCharsets.UTF_8);
        String endpoint = query.isEmpty()
            ? ("https://tenor.googleapis.com/v2/featured?key=" + encodedKey + "&limit=" + limit + "&media_filter=tinygif,nanogif&contentfilter=medium")
            : ("https://tenor.googleapis.com/v2/search?key=" + encodedKey + "&q=" + URLEncoder.encode(query, StandardCharsets.UTF_8) + "&limit=" + limit + "&media_filter=tinygif,nanogif&contentfilter=medium");

        HttpRequest req = HttpRequest.newBuilder(URI.create(endpoint))
            .timeout(Duration.ofSeconds(8))
            .header("Accept", "application/json")
            .GET()
            .build();
        HttpResponse<String> resp = GIF_HTTP.send(req, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        if (resp.statusCode() < 200 || resp.statusCode() >= 300) {
            throw new IllegalStateException("Tenor HTTP " + resp.statusCode());
        }
        JsonObject root = JsonParser.parseString(resp.body()).getAsJsonObject();
        JsonArray out = new JsonArray();
        if (!root.has("results") || !root.get("results").isJsonArray()) return out;

        for (JsonElement el : root.getAsJsonArray("results")) {
            if (!el.isJsonObject()) continue;
            JsonObject item = el.getAsJsonObject();
            if (!item.has("media_formats") || !item.get("media_formats").isJsonObject()) continue;
            JsonObject mf = item.getAsJsonObject("media_formats");
            JsonObject tiny = mf.has("tinygif") && mf.get("tinygif").isJsonObject()
                ? mf.getAsJsonObject("tinygif")
                : (mf.has("nanogif") && mf.get("nanogif").isJsonObject() ? mf.getAsJsonObject("nanogif") : null);
            if (tiny == null) continue;
            String gifUrl = str(tiny, "url").trim();
            if (!isValidGifUrl(gifUrl)) continue;
            int w = 200;
            int h = 150;
            if (tiny.has("dims") && tiny.get("dims").isJsonArray() && tiny.getAsJsonArray("dims").size() >= 2) {
                w = tiny.getAsJsonArray("dims").get(0).getAsInt();
                h = tiny.getAsJsonArray("dims").get(1).getAsInt();
            }
            JsonObject row = new JsonObject();
            row.addProperty("id", str(item, "id"));
            row.addProperty("title", trimMax(str(item, "content_description"), 40));
            row.addProperty("gifUrl", gifUrl);
            row.addProperty("previewUrl", gifUrl);
            row.addProperty("width", Math.clamp(w, 32, 480));
            row.addProperty("height", Math.clamp(h, 32, 480));
            out.add(row);
        }
        return out;
    }

    private void sendGifSearchError(ClientSession session, String query, String message) {
        JsonObject resp = new JsonObject();
        resp.addProperty("type", "gif_search_result");
        resp.addProperty("configured", !envTrim("GIPHY_API_KEY").isEmpty() || !envTrim("TENOR_API_KEY").isEmpty());
        resp.addProperty("provider", !envTrim("GIPHY_API_KEY").isEmpty() ? "giphy" : (!envTrim("TENOR_API_KEY").isEmpty() ? "tenor" : "none"));
        resp.addProperty("query", query == null ? "" : query);
        resp.add("results", new JsonArray());
        resp.addProperty("message", message == null ? "" : message);
        safeSend(session.channel, resp);
    }

    private void handleVoxelGramCreate(ClientSession session, JsonObject msg) {
        String caption = trimMax(str(msg, "caption").trim(), 160);
        String gifUrl = str(msg, "gifUrl").trim();
        String previewUrl = str(msg, "previewUrl").trim();
        int width = msg.has("width") ? Math.clamp(msg.get("width").getAsInt(), 32, 480) : 200;
        int height = msg.has("height") ? Math.clamp(msg.get("height").getAsInt(), 32, 480) : 150;

        if (!gifUrl.isEmpty() && !isValidGifUrl(gifUrl)) {
            sendSimpleAck(session, "voxelgram_ack", false, "Only HTTPS GIPHY/Tenor GIF URLs are allowed.");
            return;
        }
        if (caption.isEmpty() && gifUrl.isEmpty()) {
            sendSimpleAck(session, "voxelgram_ack", false, "Add a caption or pick a GIF first.");
            return;
        }
        if (!previewUrl.isEmpty() && !isValidGifUrl(previewUrl)) {
            previewUrl = gifUrl;
        }
        if (previewUrl.isEmpty()) {
            previewUrl = gifUrl;
        }

        RelayPersistence.StoredVoxelPost post = new RelayPersistence.StoredVoxelPost();
        post.postId = "vg_" + UUID.randomUUID().toString().replace("-", "").substring(0, 12);
        post.authorUuid = session.uuid.toString();
        post.authorName = session.username;
        post.caption = caption;
        post.gifUrl = gifUrl;
        post.gifWidth = width;
        post.gifHeight = height;
        post.gifPreviewUrl = previewUrl;
        post.createdAtMs = System.currentTimeMillis();

        synchronized (persistence) {
            List<RelayPersistence.StoredVoxelPost> list = persistence.data().voxelPosts;
            list.add(0, post);
            while (list.size() > 60) {
                list.remove(list.size() - 1);
            }
            persistence.save();
        }
        sendSimpleAck(session, "voxelgram_ack", true, "Posted to VoxelGram!");
        broadcastVoxelGramSync();
    }

    private void handleVoxelGramLike(ClientSession session, JsonObject msg) {
        String postId = str(msg, "postId").trim();
        if (postId.isEmpty()) return;
        String selfKey = session.uuid.toString();
        boolean changed = false;
        synchronized (persistence) {
            for (RelayPersistence.StoredVoxelPost p : persistence.data().voxelPosts) {
                if (postId.equals(p.postId)) {
                    if (p.likedByUuids == null) p.likedByUuids = new ArrayList<>();
                    if (!p.likedByUuids.remove(selfKey)) {
                        p.likedByUuids.add(selfKey);
                    }
                    changed = true;
                    break;
                }
            }
            if (changed) persistence.save();
        }
        if (changed) {
            broadcastVoxelGramSync();
        }
    }

    private void handleVoxelGramDelete(ClientSession session, JsonObject msg) {
        String postId = str(msg, "postId").trim();
        if (postId.isEmpty()) return;
        String selfKey = session.uuid.toString();
        boolean removed = false;
        synchronized (persistence) {
            removed = persistence.data().voxelPosts.removeIf(p -> postId.equals(p.postId) && selfKey.equals(p.authorUuid));
            if (removed) persistence.save();
        }
        if (removed) {
            sendSimpleAck(session, "voxelgram_ack", true, "Post deleted.");
            broadcastVoxelGramSync();
        }
    }

    private void broadcastVoxelGramSync() {
        for (ClientSession s : sessionsByUuid.values()) {
            sendVoxelGramSync(s);
        }
    }

    private void sendVoxelGramSync(ClientSession session) {
        JsonObject pkt = new JsonObject();
        pkt.addProperty("type", "voxelgram_sync");
        JsonArray arr = new JsonArray();
        synchronized (persistence) {
            for (RelayPersistence.StoredVoxelPost p : persistence.data().voxelPosts) {
                JsonObject o = new JsonObject();
                o.addProperty("postId", p.postId == null ? "" : p.postId);
                o.addProperty("authorUuid", p.authorUuid == null ? "" : p.authorUuid);
                o.addProperty("authorName", p.authorName == null ? "Player" : p.authorName);
                o.addProperty("caption", p.caption == null ? "" : p.caption);
                o.addProperty("gifUrl", p.gifUrl == null ? "" : p.gifUrl);
                o.addProperty("gifWidth", p.gifWidth > 0 ? p.gifWidth : 200);
                o.addProperty("gifHeight", p.gifHeight > 0 ? p.gifHeight : 150);
                o.addProperty("gifPreviewUrl", p.gifPreviewUrl == null ? "" : p.gifPreviewUrl);
                o.addProperty("createdAtMs", p.createdAtMs);
                JsonArray likes = new JsonArray();
                if (p.likedByUuids != null) {
                    for (String u : p.likedByUuids) likes.add(u);
                }
                o.add("likedByUuids", likes);
                arr.add(o);
            }
        }
        pkt.add("posts", arr);
        safeSend(session.channel, pkt);
    }

    private static String envTrim(String name) {
        String v = System.getenv(name);
        return v == null ? "" : v.trim();
    }

    private static int parsePositiveInt(String s, int fallback) {
        if (s == null || s.isBlank()) return fallback;
        try {
            int v = Integer.parseInt(s.trim());
            return v > 0 ? v : fallback;
        } catch (NumberFormatException ex) {
            return fallback;
        }
    }

    private static String trimMax(String s, int max) {
        if (s == null) return "";
        return s.length() > max ? s.substring(0, max) : s;
    }

    private void sendFullSync(ClientSession session) {
        sendFriendsSync(session);
        sendConversationsSync(session);
        sendCallState(session, callsByPlayer.get(session.uuid));
        sendTodoSync(session);
        sendVoxelGramSync(session);
    }

    private void sendFriendsSync(ClientSession session) {
        JsonObject pkt = new JsonObject();
        pkt.addProperty("type", "friends_sync");
        JsonArray friendsArr = new JsonArray();
        JsonArray incomingArr = new JsonArray();
        JsonArray sentArr = new JsonArray();
        JsonArray blockedArr = new JsonArray();

        String selfKey = session.uuid.toString();
        synchronized (persistence) {
            RelayPersistence.RelayStateData data = persistence.data();
            for (String fKey : setFor(data.friends, selfKey)) {
                UUID fUuid = parseUuidOrNull(fKey);
                if (fUuid == null) continue;
                ClientSession onlineSess = sessionsByUuid.get(fUuid);
                RelayPersistence.AccountRecord acc = data.accounts.get(fKey);
                JsonObject fo = new JsonObject();
                fo.addProperty("uuid", fKey);
                fo.addProperty("username", onlineSess != null ? onlineSess.username : (acc != null ? acc.username : "Unknown"));
                fo.addProperty("online", onlineSess != null);
                fo.addProperty("presence", onlineSess != null ? onlineSess.presence : "Offline");
                fo.addProperty("lastSeenMs", acc != null ? acc.lastSeenMs : 0L);
                friendsArr.add(fo);
            }

            for (Map.Entry<String, Long> e : mapFor(data.incomingRequests, selfKey).entrySet()) {
                JsonObject ro = new JsonObject();
                ro.addProperty("fromUuid", e.getKey());
                ro.addProperty("fromUsername", usernameFor(e.getKey()));
                ro.addProperty("toUuid", selfKey);
                ro.addProperty("toUsername", session.username);
                ro.addProperty("createdAtMs", e.getValue());
                incomingArr.add(ro);
            }

            for (Map.Entry<String, Map<String, Long>> entry : data.incomingRequests.entrySet()) {
                Long ts = entry.getValue().get(selfKey);
                if (ts != null) {
                    JsonObject ro = new JsonObject();
                    ro.addProperty("fromUuid", selfKey);
                    ro.addProperty("fromUsername", session.username);
                    ro.addProperty("toUuid", entry.getKey());
                    ro.addProperty("toUsername", usernameFor(entry.getKey()));
                    ro.addProperty("createdAtMs", ts);
                    sentArr.add(ro);
                }
            }

            for (String bKey : setFor(data.blocked, selfKey)) {
                JsonObject bo = new JsonObject();
                bo.addProperty("uuid", bKey);
                bo.addProperty("username", usernameFor(bKey));
                bo.addProperty("online", false);
                bo.addProperty("presence", "Blocked");
                bo.addProperty("lastSeenMs", 0L);
                blockedArr.add(bo);
            }
        }

        pkt.add("friends", friendsArr);
        pkt.add("incoming", incomingArr);
        pkt.add("sent", sentArr);
        pkt.add("blocked", blockedArr);
        safeSend(session.channel, pkt);
    }

    private void sendConversationsSync(ClientSession session) {
        JsonObject pkt = new JsonObject();
        pkt.addProperty("type", "conversations_sync");
        JsonArray arr = new JsonArray();
        String selfKey = session.uuid.toString();

        synchronized (persistence) {
            List<RelayPersistence.StoredConversation> mine = new ArrayList<>();
            for (RelayPersistence.StoredConversation c : persistence.data().conversations.values()) {
                if (c.memberUuids.contains(selfKey)) {
                    mine.add(c);
                }
            }
            mine.sort((a, b) -> Long.compare(b.updatedAtMs, a.updatedAtMs));
            for (RelayPersistence.StoredConversation c : mine) {
                JsonObject co = new JsonObject();
                co.addProperty("conversationId", c.conversationId);
                co.addProperty("title", resolveConversationTitleFor(c, session.uuid));
                co.addProperty("group", c.group);
                co.addProperty("updatedAtMs", c.updatedAtMs);

                JsonArray mu = new JsonArray();
                JsonArray mn = new JsonArray();
                for (String m : c.memberUuids) {
                    mu.add(m);
                    mn.add(usernameFor(m));
                }
                co.add("memberUuids", mu);
                co.add("memberNames", mn);

                JsonArray msgs = new JsonArray();
                for (RelayPersistence.StoredMessage m : c.messages) {
                    msgs.add(serializeMessage(m));
                }
                co.add("messages", msgs);
                arr.add(co);
            }
        }
        pkt.add("conversations", arr);
        safeSend(session.channel, pkt);
    }

    private JsonObject serializeMessage(RelayPersistence.StoredMessage m) {
        JsonObject o = new JsonObject();
        o.addProperty("messageId", m.messageId);
        o.addProperty("conversationId", m.conversationId);
        o.addProperty("senderUuid", m.senderUuid);
        o.addProperty("senderName", m.senderName);
        o.addProperty("timestampMs", m.timestampMs);
        o.addProperty("text", m.text == null ? "" : m.text);
        o.addProperty("photoName", m.photoName == null ? "" : m.photoName);
        o.addProperty("photoB64", m.photoB64 == null ? "" : m.photoB64);
        return o;
    }

    private void broadcastFriendUpdatesToFriendsOf(UUID playerUuid) {
        Set<String> friendIds;
        synchronized (persistence) {
            friendIds = new HashSet<>(setFor(persistence.data().friends, playerUuid.toString()));
        }
        for (String fKey : friendIds) {
            UUID fUuid = parseUuidOrNull(fKey);
            if (fUuid != null) {
                ClientSession fs = sessionsByUuid.get(fUuid);
                if (fs != null) {
                    sendFriendsSync(fs);
                }
            }
        }
    }

    private void sendFriendAck(ClientSession session, boolean ok, String message) {
        JsonObject pkt = new JsonObject();
        pkt.addProperty("type", "friend_ack");
        pkt.addProperty("ok", ok);
        pkt.addProperty("message", message);
        safeSend(session.channel, pkt);
    }

    private void notifyToast(UUID recipient, String category, String title, String body, UUID actorUuid) {
        ClientSession s = sessionsByUuid.get(recipient);
        if (s != null) {
            sendToast(s.channel, category, title, body, actorUuid);
        }
    }

    private void sendToast(Channel ch, String category, String title, String body, UUID actorUuid) {
        JsonObject pkt = new JsonObject();
        pkt.addProperty("type", "toast");
        pkt.addProperty("category", category);
        pkt.addProperty("title", title);
        pkt.addProperty("body", body);
        pkt.addProperty("actorUuid", actorUuid != null ? actorUuid.toString() : new UUID(0L, 0L).toString());
        safeSend(ch, pkt);
    }

    private void sendError(Channel ch, String type, String message) {
        JsonObject pkt = new JsonObject();
        pkt.addProperty("type", type);
        pkt.addProperty("message", message);
        safeSend(ch, pkt);
    }

    private void safeSend(Channel ch, JsonObject obj) {
        try {
            if (ch != null && ch.isActive()) {
                ch.writeAndFlush(new TextWebSocketFrame(GSON.toJson(obj)));
            }
        } catch (Exception ignored) {
        }
    }

    private void closeWithCode(Channel ch, int statusCode, String reason) {
        try {
            if (ch != null && ch.isActive()) {
                ch.writeAndFlush(new CloseWebSocketFrame(statusCode, reason)).addListener(ChannelFutureListener.CLOSE);
            }
        } catch (Exception ignored) {
        }
    }

    private RelayPersistence.AccountRecord findAccountByUsernameIgnoreCase(String username) {
        for (RelayPersistence.AccountRecord acc : persistence.data().accounts.values()) {
            if (acc.username != null && acc.username.equalsIgnoreCase(username)) {
                return acc;
            }
        }
        return null;
    }

    private String usernameFor(String uuidStr) {
        UUID u = parseUuidOrNull(uuidStr);
        if (u != null) {
            ClientSession s = sessionsByUuid.get(u);
            if (s != null) return s.username;
        }
        RelayPersistence.AccountRecord acc = persistence.data().accounts.get(uuidStr);
        return acc != null && acc.username != null ? acc.username : "Player";
    }

    private String resolveConversationTitleFor(RelayPersistence.StoredConversation conv, UUID viewer) {
        if (conv.group) return conv.title;
        String vStr = viewer.toString();
        for (String m : conv.memberUuids) {
            if (!m.equals(vStr)) {
                return usernameFor(m);
            }
        }
        return "Direct Message";
    }

    private static String dmConversationId(UUID a, UUID b) {
        String s1 = a.toString();
        String s2 = b.toString();
        return s1.compareTo(s2) <= 0 ? "dm:" + s1 + ":" + s2 : "dm:" + s2 + ":" + s1;
    }

    private static Set<String> setFor(Map<String, Set<String>> map, String key) {
        return map.computeIfAbsent(key, k -> new LinkedHashSet<>());
    }

    private static Map<String, Long> mapFor(Map<String, Map<String, Long>> map, String key) {
        return map.computeIfAbsent(key, k -> new LinkedHashMap<>());
    }

    private static String str(JsonObject obj, String key) {
        if (obj == null || !obj.has(key) || obj.get(key).isJsonNull()) return "";
        try {
            return obj.get(key).getAsString();
        } catch (Exception ex) {
            return "";
        }
    }

    private static UUID parseUuidOrNull(String s) {
        if (s == null || s.isBlank()) return null;
        try {
            UUID u = UUID.fromString(s.trim());
            return u.equals(new UUID(0L, 0L)) ? null : u;
        } catch (Exception ex) {
            return null;
        }
    }

    private static String sanitizeUsername(String raw) {
        if (raw == null) return "";
        String trimmed = raw.trim();
        if (trimmed.length() > 32) trimmed = trimmed.substring(0, 32);
        return trimmed;
    }

    private void logConnectionCount(String event) {
        System.out.println("[VoxPhone Relay | Port " + getPort() + " | Active: " + sessionsByUuid.size() + "] " + event);
    }

    public void shutdownCleanly() {
        keepAliveScheduler.shutdownNow();
        persistence.save();
        persistence.close();
        try {
            if (serverChannel != null) {
                serverChannel.close().syncUninterruptibly();
            }
        } catch (Exception ignored) {
        }
        if (bossGroup != null) bossGroup.shutdownGracefully(0, 1, TimeUnit.SECONDS).syncUninterruptibly();
        if (workerGroup != null) workerGroup.shutdownGracefully(0, 1, TimeUnit.SECONDS).syncUninterruptibly();
    }
}

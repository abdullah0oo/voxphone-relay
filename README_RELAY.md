# VoxPhone Standalone Relay Server (`voxphone-relay.jar`)

The VoxPhone Relay Server powers username-only friends, real-time presence, DMs & group chats, and cross-server Voice & FaceTime calls from the **Minecraft Main Menu**, **Singleplayer**, or **any Multiplayer/Vanilla server**.

---

## 1. Deploy Free on Render.com (Docker Web Service)

1. Push this repository (or the `relay-server/` folder) to GitHub.
2. On [Render.com](https://render.com), click **New + -> Web Service** and select your repo:
   - **Root Directory**: `relay-server`
   - **Runtime**: `Docker` (auto-detects `relay-server/Dockerfile`)
   - **Health Check Path**: `/health` (both `GET /` and `GET /health` return `200 OK` `"OK"` on the same port as WebSocket!)
3. Configure Environment Variables in Render:
   - `RELAY_PASSCODE` *(optional)*: shared secret so random scanners cannot register.
   - `DATABASE_URL` *(optional — recommended on Render Free)*: attach a Render PostgreSQL database and paste its Internal Database URL so friends, accounts, and messages persist across container restarts. Without `DATABASE_URL`, the server automatically falls back to `relay_state.json`.
   - `PORT` is automatically injected by Render (the server binds to `0.0.0.0:$PORT`, defaulting to `8765`).
4. Once deployed, copy your Render URL (e.g., `https://voxphone-relay.onrender.com`), open Minecraft -> **VoxPhone -> Settings -> Net**, paste **`wss://voxphone-relay.onrender.com`** (or even the bare `https://...` URL — VoxPhone auto-converts `https://` to `wss://`!), enter your optional passcode, and click **Connect / Save**.

---

## 2. Local PC & Playit.gg Custom TCP Hosting

Requires **Java 21**.

- **Windows**: `start-relay.bat` (or `start-relay.bat 8765 mysecretpass`)
- **Linux / macOS**: `./start-relay.sh` (or `./start-relay.sh 8765 mysecretpass`)
- **Playit.gg**: Create a Custom TCP tunnel pointing to `127.0.0.1:8765`, then paste your public Playit address (`example.gl.at.ply.gg:12345`) directly into **Settings -> Net**.

---

## 3. Environment Variables & CLI Options

```text
java -jar voxphone-relay.jar --port 8765 --passcode <secret> --max-frame-kb 128 --max-photo-kb 512
```

| Env Var | CLI Flag | Default | Purpose |
| :--- | :--- | :--- | :--- |
| `PORT` | `--port` | `8765` | Bound port on `0.0.0.0` (HTTP health + WebSocket) |
| `RELAY_PASSCODE` | `--passcode` | *(none)* | Optional shared passcode gate |
| `DATABASE_URL` | `--database-url` | *(none)* | Optional PostgreSQL URL (`postgres://...` or `jdbc:postgresql://...`) |
| `MAX_FRAME_KB` | `--max-frame-kb` | `128` | Max FaceTime frame size synced to clients on connect |
| `MAX_PHOTO_KB` | `--max-photo-kb` | `512` | Max gallery photo size synced to clients on connect |

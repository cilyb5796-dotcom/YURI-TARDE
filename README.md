# Portable Trading Journal — Plug-and-Play Local Server

A 100% portable, zero-dependency local server project with full creator-level editing and live shared storage. Anyone connected to the server sees and edits the exact same live JSON file — whether **you** host it on your PC or **someone else** downloads the folder and hosts it on theirs.

## Project Files

- `index.html` — Frontend UI (uses relative `./api/*` paths when served, or falls back to `IndexedDB + localStorage` when opened standalone).
- `server.js` — Zero-dependency Node.js server (`node:http`, binds to `0.0.0.0`, full CORS + PNA, SSE real-time sync, atomic writes, rolling backups).
- `server.py` — Zero-dependency Python 3 server (`ThreadingHTTPServer`, identical REST API & data schema).
- `package.json` — Standard Node.js manifest (`npm start` works out of the box; zero external packages needed).
- `start.bat` — One-click Windows launcher (auto-creates `data/`, prints Local + LAN IP URLs, checks Node.js / Python 3 and optional dependencies, offers `winget` Node.js LTS install if missing, or opens standalone `index.html`).
- `start.sh` — One-click macOS/Linux launcher.
- `data/journal-data.json` — Auto-created on first run (if a legacy `./data.json` sits in the root folder, it is auto-imported on first run). Up to 25 rolling backups are saved in `data/backups/`.

## Step-by-Step Setup

### Option A: Host it on **your** PC (share live with friends / other devices)
1. **Windows:** Double-click `start.bat` (or run `start.bat 9000` for a custom port).
   - **macOS / Linux:** Run `./start.sh` (first time: `chmod +x start.sh`).
   - **Alternative:** `npm start` or `node server.js` or `python server.py`.
2. The terminal prints both:
   - **Local URL:** `http://localhost:8787` (opened automatically by `start.bat`)
   - **LAN / Wi-Fi URL:** `http://192.168.x.x:8787` (also copyable inside **Sync & Host** in the app)
3. **Share on the same Wi-Fi / LAN:** Send the `http://192.168.x.x:8787` URL to any phone, tablet, or PC on your network.
   - If Windows Firewall prompts, allow access on **Private networks**.
4. **Share over the Internet (tunnel):** Keep `start.bat` running, then open a second terminal and run either:
   - **Cloudflare Tunnel (no account needed):** `cloudflared tunnel --url http://localhost:8787`
   - **ngrok:** `ngrok http 8787`
   - Share the generated `https://...` URL — all connected users edit and sync the exact same live file.

### Option B: Share the folder so **others** host it on **their** PC
1. Zip this folder:
   - **Clean template:** exclude the `data/` folder so they start fresh (it auto-creates on first run).
   - **Pre-loaded copy:** include `data/` (or drop a `data.json` export in the root folder).
2. They extract the zip anywhere and double-click `start.bat` (Windows) or run `./start.sh` (macOS/Linux).
3. Missing `data/` and `data/backups/` folders and `data/journal-data.json` are created automatically — zero database setup, zero hardcoded paths.

## REST API Endpoints (Relative `./api/*`)

| Method & Path | Description |
| --- | --- |
| `GET /api/health` | Server status, engine, revision, client count, backup count, detected `lanUrls` |
| `GET /api/data` | Load full shared workspace JSON |
| `PUT /api/data` / `POST /api/data` | Save/replace workspace JSON (optimistic revision check returns `409` on concurrent conflict unless `force: true`) |
| `PATCH /api/data` | Partial update (merges `settings` and `dailyNotes` without wiping omitted fields) |
| `DELETE /api/data` | Clear/reset workspace to `0.00` (auto-saves a backup snapshot first) |
| `POST /api/data/merge` | Atomic server-side non-destructive merge (`entries`, `dailyNotes`, `journal.tabs`, optional `settings`, duplicate skipping) |
| `GET /api/entries` / `POST /api/entries` | List or create individual trade entries |
| `PUT/PATCH /api/entries/:id` / `DELETE /api/entries/:id` | Update or delete a single trade entry |
| `PUT/POST /api/daily-notes/:date` / `DELETE /api/daily-notes/:date` | Save or delete a single `YYYY-MM-DD` reflection |
| `GET /api/events` | Real-time Server-Sent Events (SSE) stream notifying all clients on changes (with automatic polling fallback) |
| `GET /api/export/json` / `GET /api/export/csv` | Direct JSON or CSV export downloads |
| `GET /api/backups` / `GET /api/backup/download` / `POST /api/backups/restore` | List, download, or restore rolling backups |

## Creator Control & Data Import/Merge
- Zero read-only modes, login walls, or owner locks — every user can edit, customize, create, duplicate, reorder, and delete everything.
- Click **Customize** (or **Edit Mode**, or double-click any header/KPI label) to edit trader name, pair, dashboard title, custom account badge text, currency symbol, starting balance, subtitles, and optional count offsets.
- Click **Import / Merge** (or drag & drop a `.json`, `.csv`, `.tsv`, or `.txt` file anywhere onto the page) to paste or upload external data with a live preview, **Merge** (safe default, duplicate skipping on, uses atomic `POST ./api/data/merge` when connected), or **Replace** mode.

## Environment Variables

| Variable | Default | Description |
| --- | --- | --- |
| `HOST` | `0.0.0.0` | Network interface to bind |
| `PORT` | `8787` | Preferred port (auto-increments if busy) |

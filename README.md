# Portable Hybrid Trading Journal (Local Server + GitHub Pages)

A 100% portable **Hybrid** trading journal that runs automatically **without editing a single line of code** in either mode:

- **Shared Server Mode (`Shared Server`)** — launched via `start.bat` / `start.sh` / `server.js` / `server.py`: saves shared live data to an auto-created `./data.json` (with rolling backups in `./data/backups/`), broadcasts live updates over SSE, and works across localhost, LAN Wi-Fi (`192.168.x.x`), Cloudflare Tunnel, and ngrok.
- **Static Browser Mode (`Browser Local`)** — hosted on **GitHub Pages** or opened directly via `index.html`: automatically detects no API server within ~1.5s, switches seamlessly to `IndexedDB + localStorage` with zero errors or polling spam, and preserves every single edit across refreshes.

## Project Structure

- `index.html` — Root entry point (works directly on GitHub Pages with no build step, and uses relative `./api/*` paths when served).
- `.nojekyll` — Tells GitHub Pages to serve files directly without Jekyll processing.
- `vercel.json` / `.vercelignore` — Configures Vercel to deploy `index.html` as a pure static site (prevents `FUNCTION_INVOCATION_FAILED` from `server.js`).
- `server.js` — Zero-dependency Node.js server (`0.0.0.0`, full CORS + Private Network Access, SSE live sync, atomic writes, rolling backups).
- `server.py` — Zero-dependency Python 3 server (identical REST API and `./data.json` schema).
- `package.json` — Standard Node.js manifest (`npm start` works out of the box; zero external packages required).
- `start.bat` / `start.sh` — One-click launchers (Windows / macOS / Linux).
- `data.json` — Auto-created on first run in Server Mode (listed in `.gitignore` so private trades aren't accidentally committed to public GitHub repos).

## (1) Run as Local Shared Server (`start.bat`)

1. **Windows:** Double-click `start.bat` (or pass a custom port: `start.bat 9000`).
   - **macOS / Linux:** Run `./start.sh` (`chmod +x start.sh` once).
   - **Manual:** `npm start`, `node server.js`, or `python server.py`.
2. `start.bat` automatically creates `./data/backups/`, detects Node.js or Python 3 (and installs packages only if dependencies exist), auto-creates `./data.json`, opens the browser, and prints both:
   - **Local URL:** `http://localhost:8787`
   - **LAN / Wi-Fi URL:** `http://192.168.x.x:8787` (also copyable inside **Shared Server** pill in the app)
3. **Share on the same Wi-Fi:** Send the `http://192.168.x.x:8787` URL to any phone/tablet/PC. Allow **Private networks** if Windows Firewall prompts.
4. **Share over the Internet:** Keep `start.bat` running, then open a second terminal:
   - Cloudflare Tunnel: `cloudflared tunnel --url http://localhost:8787`
   - ngrok: `ngrok http 8787`
5. **Share folder for others to self-host:** Zip this folder (omit `data.json` and `data/` for a clean copy, or include `data.json` to share your current data).

## (2) Deploy Directly to GitHub Pages

1. Upload/push all root files (`index.html`, `.nojekyll`, `README.md`, `server.js`, `server.py`, `start.bat`, `start.sh`, `package.json`, `.gitignore`) to your GitHub repository.
2. Go to **Repository → Settings → Pages**.
3. Under **Build and deployment → Source**, choose **Deploy from a branch**.
4. Select branch **`main`** and folder **`/ (root)`**, then click **Save**.
5. Wait ~30–60 seconds and open your GitHub Pages URL (`https://<username>.github.io/<repo>/`).
6. The status pill automatically shows **`Browser Local`** — every user gets full creator editing, auto-saved to their own browser.

## Transfer Data Between Localhost & GitHub Pages

- Click **Export JSON** (or **Export CSV**) to save a backup file.
- Open the target site (Local Server or GitHub Pages) and click **Import / Merge** (or drag & drop the file anywhere on the page).
- Choose **Merge with Existing (Safe)** to combine without losing existing data, or **Replace Existing Data** to overwrite.

## REST API Endpoints (Server Mode, relative `./api/*`)

| Endpoint | Purpose |
| --- | --- |
| `GET /api/health` | Health probe (~1.5s auto-detect), storage filename, revision, connected clients, `lanUrls` |
| `GET /api/data` | Load shared `./data.json` |
| `PUT / POST /api/data` | Save/replace (`409` on concurrent revision conflict unless `force: true`) |
| `PATCH /api/data` | Partial update (`settings`, `dailyNotes`, `entries`, `journal`) |
| `DELETE /api/data` | Reset workspace to `0.00` (auto-backup created first) |
| `POST /api/data/merge` | Atomic server-side non-destructive merge |
| `GET / POST /api/entries` | List or create trade entries |
| `PUT / PATCH / DELETE /api/entries/:id` | Update or delete a single trade entry |
| `PUT / POST / DELETE /api/daily-notes/:date` | Save or delete a single `YYYY-MM-DD` reflection |
| `GET /api/events` | SSE live push stream for all connected clients |
| `GET /api/export/json` / `GET /api/export/csv` | Direct JSON / CSV download |
| `GET /api/backups` / `GET /api/backup/download` / `POST /api/backups/restore` | Rolling backups |

# VatWatch

A simple web page for checking on an ELEGOO Saturn 4 Ultra resin printer, from any device on your network. No cloud, no account.

![VatWatch showing a print in progress, using a simulated printer](docs/preview.png)

- See progress, time left, temperatures and release film wear
- Watch the camera
- Send `.goo` or `.ctb` files, then start, pause or stop prints
- Browse files and past prints with previews, sorted by date, name, size, resin or print time
- Feed dashboards and widgets from one small JSON endpoint

> Early version. Status, history and camera work on a Saturn 4 Ultra with firmware V1.5.2. Uploads and print controls have only been tested against a simulated printer.

## Install

You need Docker, and a fixed IP for the printer.

```bash
git clone https://github.com/JaimeNufio/vatwatch.git
cd vatwatch
cp .env.example .env    # set PRINTER_IP, and API_KEY if you want controls locked
docker compose up -d
```

Open `http://YOUR-SERVER:8485`.

Keep it on your home network or VPN: anyone who can reach the page can see the status and camera.

### API key

Optional. Set `API_KEY` in `.env` to lock uploads and print controls (make one with `openssl rand -hex 24`), then run `docker compose up -d`.

Then open **Settings** (the cog, top right) and paste the same value. Each browser remembers it. Leave `API_KEY` blank to turn this off.

## Widgets

| Path | Use |
|---|---|
| `/api/status` | Everything as flat JSON |
| `/api/events` | The same JSON, pushed live |
| `/widget` | Small page to embed, `/widget?picture` adds the camera |
| `/api/camera/snapshot.jpg` | Last saved picture, kept through restarts. Its age is in `/api/status` |
| `/api/camera/stream` | Live video (MJPEG) |
| `/metrics` | Prometheus |

Widgets never reach the printer: VatWatch keeps one camera session and serves everyone from it. `CAMERA_MODE` decides when that session is open: `prints` (default, from layer 3), `always`, or `on-demand`.

Requests that change something are `POST` and need an `X-VatWatch: 1` header, plus `X-Api-Key` if you set one.

## Bambu Lab printers

A second, smaller service gives a Bambu printer the same status and camera addresses, so a dashboard can treat both printers alike. It has no page of its own and only watches. It is written for the X2D, and has only been tested against a simulated one so far.

1. On the printer, turn on **LAN Only Liveview** and note the IP address and access code. LAN Only mode and Developer Mode can stay off, so Bambu Handy keeps working.
2. In `.env`, set `COMPOSE_PROFILES=bambu`, `BAMBU_IP` and `BAMBU_ACCESS_CODE`, then run `docker compose up -d`.

It answers on port 8488: `/api/status`, `/api/events`, `/api/camera/snapshot.jpg`, `/api/camera/stream` and `/api/camera/debug`. Shared status fields have the same names. Resin fields are left out, and nozzle and bed temperatures are added.

Bambu printers accept very few local camera viewers, often just one. While VatWatch holds the camera, other apps on your network may not get a picture. Set `BAMBU_CAMERA_MODE=on-demand` to open it only while someone is watching.

## Good to know

The printer doesn't report file sizes or dates. VatWatch reads those, plus resin, print time and a preview, from each `.goo` you upload through it, and keeps them in the `data` volume. For other files it shows what it can find in the print history.

The printer allows only a couple of camera viewers, and a session that isn't closed properly stays stuck until a power-cycle. VatWatch shares one session between everyone and closes it when nobody is watching. The ELEGOO app takes a slot too while its camera is open. Stop the container with `docker stop`, not `docker kill`.

The printer sends video over UDP, so ports 8486-8487/udp must reach the container. Change them with `CAMERA_UDP_PORT`.

If the camera misbehaves, check the camera log in **Settings**, or `/api/camera/debug`. Set `CAMERA_LOG=debug` for full ffmpeg output.

## Development

```bash
bun test/fake-printer.js                 # simulated printer
PRINTER_IP=127.0.0.1 node server.js      # needs Node 22+

node test/fake-bambu.js                  # simulated Bambu X2D
PRINTER_IP=127.0.0.1 ACCESS_CODE=12345678 node bambu.js
```

Not affiliated with ELEGOO.

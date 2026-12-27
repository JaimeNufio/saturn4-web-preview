# VatWatch

A simple web page for checking on an ELEGOO Saturn 4 Ultra resin printer, from any device on your network. No cloud, no account.

![VatWatch showing a print in progress, using a simulated printer](docs/preview.png)

- See progress, time left, temperatures and release film wear
- Watch the camera
- Send `.goo` or `.ctb` files, then start, pause or stop prints
- Feed dashboards and widgets from one small JSON endpoint

> Early version: tested against a simulated printer, not yet on real hardware.

## Install

You need Docker, and a fixed IP for the printer.

```bash
git clone https://github.com/JaimeNufio/vatwatch.git
cd vatwatch
cp .env.example .env    # set PRINTER_IP, and API_KEY if you want controls locked
docker compose up -d
```

Open `http://YOUR-SERVER:8485`.

Keep it on your home network or VPN. `API_KEY` protects the controls, but anyone who can reach the page can see the status and camera.

## Widgets

| Path | Use |
|---|---|
| `/api/status` | Everything as flat JSON |
| `/api/events` | The same JSON, pushed live |
| `/widget` | Small page to embed |
| `/api/camera/snapshot.jpg` | One picture |
| `/metrics` | Prometheus |

Requests that change something are `POST` and need an `X-VatWatch: 1` header, plus `X-Api-Key` if you set one.

## Good to know

The printer allows only a couple of camera viewers, and a session that isn't closed properly stays stuck until a power-cycle. VatWatch shares one session between everyone and closes it when nobody is watching. The ELEGOO app takes a slot too while its camera is open. Stop the container with `docker stop`, not `docker kill`.

The printer sends video over UDP, so ports 8486-8487/udp must reach the container. Change them with `CAMERA_UDP_PORT`.

If the camera misbehaves, open **Camera log** under the picture, or `/api/camera/debug`. Set `CAMERA_LOG=debug` for full ffmpeg output.

## Development

```bash
bun test/fake-printer.js                 # simulated printer
PRINTER_IP=127.0.0.1 node server.js      # needs Node 22+
```

Not affiliated with ELEGOO.

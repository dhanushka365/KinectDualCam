# Dual Kinect Streaming Setup

Stream two Azure Kinect sensors to a browser using **Kafka** for frame transport and **SignalR** for real-time delivery to the Next.js frontend.

## Architecture

```
[Kinect 0] ──┐
             ├── KinectStream.Capture (.NET Worker) ──► Kafka topics
[Kinect 1] ──┘         kinect.frames.0 / .1 / kinect.health
                                    │
                                    ▼
                         KinectStream.Api (.NET)
                         Kafka consumer → SignalR hub
                                    │
                                    ▼
                         Next.js frontend (browser)
```

## Prerequisites

1. **Azure Kinect DK** × 2 with [Azure Kinect SDK](https://learn.microsoft.com/en-us/azure/kinect-dk/sensor-sdk-download) installed on Windows
2. **Docker Desktop** (for Kafka)
3. **.NET 8 SDK**
4. **Node.js 20+**

## Fix: One Kinect Working, Other Blinking

A blinking LED usually means **power or USB bandwidth failure**. Try these in order:

1. **Separate USB 3.0 controllers** — plug each Kinect into a different USB 3.0 root port (not a hub). Two Kinects on one controller often cause one device to drop.
2. **Powered USB 3.0 hub** — each Kinect needs up to 7.5 W; use a powered hub if ports are underpowered.
3. **Staggered startup** — this project waits 2 seconds between opening device 0 and device 1 (`Capture:DeviceOpenDelayMs`).
4. **Lower resolution / FPS** — default is 1280×720 @ 15 fps to reduce USB load. Edit `backend/KinectStream.Capture/appsettings.json`.
5. **Verify both devices in Azure Kinect Viewer** — if one blinks there too, it is hardware/USB, not this app.
6. **Update firmware** — use Azure Kinect Firmware Tool.

Run device check:

```powershell
# After installing Azure Kinect SDK
k4a_list_devices
```

## Quick Start

### 1. Start Kafka

```powershell
cd "i:\Kinect Dual Cam setup"
docker compose up -d
```

### 2. Start the .NET API (SignalR gateway)

```powershell
cd backend\KinectStream.Api
dotnet run
```

Runs at http://localhost:5000

### 3. Start Kinect capture worker

The Azure Kinect SDK requires **x64** (not AnyCPU). The capture project handles this automatically; if you still see a platform error, run with `-p:Platform=x64`.

**Development (no hardware — mock streams):**

```powershell
cd backend\KinectStream.Capture
$env:ASPNETCORE_ENVIRONMENT="Development"
dotnet run
```

**Production (real Kinects):**

```powershell
cd backend\KinectStream.Capture
dotnet run
```

Ensure `Capture:UseMockMode` is `false` in `appsettings.json`.

### 4. Start Next.js frontend

```powershell
cd frontend
copy .env.local.example .env.local
npm install
npm run dev
```

Open http://localhost:3000 — you should see both streams side by side.

## Configuration

| Setting | File | Description |
|---------|------|-------------|
| `Capture:UseMockMode` | Capture appsettings | `true` = synthetic test pattern |
| `Capture:DeviceOpenDelayMs` | Capture appsettings | Delay before opening 2nd Kinect |
| `Capture:MaxDevices` | Capture appsettings | Number of streams (default 2) |
| `Kafka:BootstrapServers` | Both appsettings | Kafka broker address |
| `NEXT_PUBLIC_API_URL` | frontend `.env.local` | .NET API URL for SignalR |

## Kafka Topics

| Topic | Content |
|-------|---------|
| `kinect.frames.0` | JPEG frames from Kinect index 0 |
| `kinect.frames.1` | JPEG frames from Kinect index 1 |
| `kinect.health` | Device status JSON |

## Project Structure

```
backend/
  KinectStream.Capture/   # Worker: reads Kinects, publishes to Kafka
  KinectStream.Api/       # Web API: Kafka → SignalR
  KinectStream.Shared/    # Shared models & topic names
frontend/                 # Next.js dual-stream viewer
docker-compose.yml        # Kafka broker
```

## Troubleshooting

| Issue | Fix |
|-------|-----|
| No frames in browser | Confirm Kafka, Capture worker, and API are all running |
| SignalR disconnected | Check CORS origins in API `appsettings.json` |
| Only one Kinect opens | See USB/power section above; increase `DeviceOpenDelayMs` |
| NuGet restore slow | Retry `dotnet restore` — large packages (Kinect SDK, Kafka) |

## Xbox Kinect v2 Note

This project targets **Azure Kinect DK**. For original Xbox Kinect v2, you would need the Kinect v2 SDK and a different capture implementation — the Kafka + SignalR pipeline stays the same.

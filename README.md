# VIA Backend (Go + NATS)

This service is the fleet control plane and realtime gateway for tenant-scoped fleet tracking.

## What it does
- Receives GPS updates over HTTP (`POST /v1/gps/update`)
- Receives trip events over HTTP (`POST /v1/trip/start`)
- Receives generic realtime events over HTTP (`POST /v1/events/publish`)
- Exposes tenant plan and service-status endpoints (`/api/v1/billing/*`, `/api/v1/service-status`)
- Exposes passenger join-request approval flow (`/api/v1/join-requests`)
- Publishes each update to NATS subject:
  - `fleet.<fleet_id>.vehicle.<vehicle_id>.gps`
  - `fleet.<fleet_id>.vehicle.<vehicle_id>.trip.<event>`
  - `fleet.<fleet_id>.vehicle.<vehicle_id>.ops.<event>`
  - `fleet.<fleet_id>.ops.<event>` for fleet-wide operational events
- Streams updates to owner/driver/passenger clients over WebSocket (`GET /ws`)
  - Fleet-wide: subscribe with `fleet_id`
  - Single vehicle: subscribe with `fleet_id` + `vehicle_id`
  - Topic selection: `topic=gps` (default), `topic=trip`, `topic=ops`, or `topic=events`
- Also exposes a spec-aligned vehicle stream route:
  - `GET /api/v1/vehicles/{id}/stream?fleet_id=<tenant>`
- Ships with an OpenAPI spec and docs page:
  - `GET /openapi.yaml`
  - `GET /docs`
- Enforces backend-side quotas:
  - location publish minimum interval (default `3s`)
  - event publish hourly cap (default `30/hour`)
  - trial tenant limits for vehicles, drivers, and active passenger approvals
- Enforces tenant lifecycle:
  - `TRIAL -> GRACE -> SUSPENDED`
  - suspended tenants are blocked from realtime publish/stream paths

## Run
1. Start NATS:
```bash
docker run -d --name via-nats -p 4222:4222 -p 8222:8222 nats:2.10 -js
```

2. Start backend:
```bash
cd via-backend
go mod tidy
STORE_BACKEND=nats go run ./cmd/gateway
```

## Environment
- `LISTEN_ADDR` default `:9090`
- `NATS_URL` default `nats://127.0.0.1:4222`
- `GOOGLE_AUTH_CLIENT_IDS` comma-separated Google OAuth client IDs allowed for `/api/v1/auth/google`

Example:

```bash
export GOOGLE_AUTH_CLIENT_IDS=your-web-client-id.apps.googleusercontent.com
```

## API examples

Publish GPS update:
```bash
curl -X POST http://localhost:9090/v1/gps/update \
  -H "Content-Type: application/json" \
  -d '{
    "fleet_id":"school-west",
    "vehicle_id":"veh_001",
    "driver_id":"drv_001",
    "route_id":"route_10",
    "latitude":6.9271,
    "longitude":79.8612,
    "speed_kph":42.4,
    "heading":188.0
  }'
```

WebSocket subscribe:
```text
ws://localhost:9090/ws?fleet_id=school-west
ws://localhost:9090/ws?fleet_id=school-west&vehicle_id=veh_001
ws://localhost:9090/ws?fleet_id=school-west&topic=trip
ws://localhost:9090/ws?fleet_id=school-west&vehicle_id=veh_001&topic=trip
ws://localhost:9090/ws?fleet_id=school-west&topic=ops
ws://localhost:9090/ws?fleet_id=school-west&topic=events
ws://localhost:9090/api/v1/vehicles/veh_001/stream?fleet_id=school-west
```

Publish trip-start event:
```bash
curl -X POST http://localhost:9090/v1/trip/start \
  -H "Content-Type: application/json" \
  -d '{
    "fleet_id":"school-west",
    "vehicle_id":"veh_001",
    "driver_id":"drv_001",
    "route_id":"route_10",
    "event":"trip_started",
    "message":"Driver started trip"
  }'
```

Publish operational event:
```bash
curl -X POST http://localhost:9090/v1/events/publish \
  -H "Content-Type: application/json" \
  -d '{
    "fleet_id":"school-west",
    "vehicle_id":"veh_001",
    "driver_id":"drv_001",
    "topic":"ops",
    "event":"driver_assigned",
    "message":"Vehicle assigned to Nimal"
  }'
```

Create a tenant trial:
```bash
curl -X POST http://localhost:9090/api/v1/billing/start-trial \
  -H "Content-Type: application/json" \
  -d '{
    "fleet_id":"school-west",
    "name":"School West Transport"
  }'
```

Read billing plan / service state:
```bash
curl "http://localhost:9090/api/v1/billing/plan?fleet_id=school-west"
curl "http://localhost:9090/api/v1/service-status?fleet_id=school-west"
```

Passenger join request:
```bash
curl -X POST http://localhost:9090/api/v1/join-requests \
  -H "Content-Type: application/json" \
  -d '{
    "user_id":"psg_001",
    "fleet_id":"school-west",
    "vehicle_id":"veh_001"
  }'
```

Owner approval:
```bash
curl "http://localhost:9090/api/v1/join-requests?fleet_id=school-west&status=pending"
curl -X POST http://localhost:9090/api/v1/join-requests/<join_request_id>/approve
```

## Routes, Services & Schedules

The gateway exposes a small PoC API for the admin app to build route libraries, define passenger-facing services, and attach schedules.

### Run locally with PostgreSQL

```bash
cd via-backend
./scripts/run-local-postgres.sh
```

This starts a Postgres container (if not already running), applies migrations, and runs the gateway on `:9090` with auth disabled and a demo fleet (`school-west`) seeded.

### Endpoints

| Method | Path | Description |
|--------|------|-------------|
| GET | `/api/v1/routes?fleet_id={fleet_id}` | List active routes with stops |
| POST | `/api/v1/routes?fleet_id={fleet_id}` | Create a route with ordered stops |
| GET | `/api/v1/services?fleet_id={fleet_id}` | List active services |
| POST | `/api/v1/services?fleet_id={fleet_id}` | Create a service (service number is generated server-side) |
| GET | `/api/v1/services/{id}` | Get a single service |
| PATCH | `/api/v1/services/{id}` | Update service-owned fields |
| GET | `/api/v1/services/{id}/route-schedules` | List schedules for a service |
| POST | `/api/v1/services/{id}/route-schedules` | Add a route schedule to a service |
| PATCH | `/api/v1/services/{id}/route-schedules/{schedule_id}` | Update a schedule |
| DELETE | `/api/v1/services/{id}/route-schedules/{schedule_id}` | Remove a schedule |

### Example flow

Create a route:
```bash
curl -X POST "http://localhost:9090/api/v1/routes?fleet_id=school-west" \
  -H "Content-Type: application/json" \
  -d '{
    "name": "Kadawatha - Colombo",
    "route_number": "R-001",
    "description": "Morning school run",
    "stops": [
      {"name": "Kadawatha Junction", "stop_order": 0, "latitude": 6.9901, "longitude": 79.9497},
      {"name": "Kelaniya", "stop_order": 1, "latitude": 6.9556, "longitude": 79.9218},
      {"name": "Colombo Fort", "stop_order": 2, "latitude": 6.9271, "longitude": 79.8612}
    ]
  }'
```

Create a service:
```bash
curl -X POST "http://localhost:9090/api/v1/services?fleet_id=school-west" \
  -H "Content-Type: application/json" \
  -d '{"name": "Colombo North School Transport"}'
```

Attach a schedule (replace `{service_id}` and `{route_id}` with the returned IDs):
```bash
curl -X POST "http://localhost:9090/api/v1/services/{service_id}/route-schedules" \
  -H "Content-Type: application/json" \
  -d '{
    "route_id": "{route_id}",
    "label": "Morning - Kadawatha",
    "start_time": "06:00",
    "end_time": "07:20",
    "active_days": [1, 2, 3, 4, 5],
    "effective_from": "2026-08-01"
  }'
```


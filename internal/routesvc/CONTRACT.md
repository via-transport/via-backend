# Route API v2 contract

`POST /api/v1/routes` creates one route and its ordered stops as a single
logical operation. The authenticated fleet identity takes precedence over the
optional `fleet_id` query parameter.

```json
{
  "name": "Coastal Express",
  "route_number": "R-42",
  "description": "Morning route",
  "is_active": true,
  "stops": [
    {
      "name": "Galle",
      "stop_order": 0,
      "latitude": 6.0329,
      "longitude": 80.2168,
      "estimated_minutes_from_start": 0
    },
    {
      "name": "Matara",
      "stop_order": 1,
      "latitude": 5.9549,
      "longitude": 80.555,
      "estimated_minutes_from_start": 35
    }
  ]
}
```

A successful `201` response returns the route fields plus server-owned route
and stop IDs, `fleet_id`, active state, timestamps, and the same stops ordered
by `stop_order`. `GET /api/v1/routes` returns an array using that response
shape.

Validation failures use HTTP `400` and the common safe envelope:

```json
{
  "error": "at least two stops required",
  "code": "route_minimum_stops",
  "request_id": "request-correlation-id"
}
```

For compatibility, the Flutter v1 mapper continues to accept and emit stops as
plain strings. The v2 mapper emits the structured shape above and accepts
structured stops, legacy string stops, or responses where `stops` is absent.

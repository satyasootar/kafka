# Kafka Live Location Tracker

Minimal black-and-white live location tracking app built with Node.js, Express, Socket.IO, KafkaJS, and Leaflet.

The app supports two login paths:

- OAuth2 / OIDC sign-in when provider variables are configured
- Username-only sign-in for the demo and fallback flow

Once logged in, the browser requests location permission, sends live updates at intervals, and shows the current user and other active users on a Leaflet map. Kafka is part of the real runtime path, not just an extra dependency: location events are published to Kafka, consumed by the Socket.IO server for live broadcasting, and consumed again by a separate database processor for persistence/logging.

## Project Overview

This project is a real-time location sharing system designed to demonstrate how auth, sockets, Kafka, and map rendering fit together in a high-throughput event stream.

Expected flow:

1. User logs in.
2. User allows location permission.
3. Frontend sends location through Socket.IO.
4. Server receives the location.
5. Server publishes the event to Kafka.
6. Kafka consumer receives the event.
7. Socket server broadcasts the update to connected users.
8. Database processor consumes the same event for persistence/logging.

## Features

- Two-page flow: login page and live map page
- OAuth2 / OIDC login support
- Username-only skip path for fast demo access
- Session-cookie authentication
- Socket.IO connection tied to authenticated user identity
- Live location updates sent at intervals
- Kafka-backed location event stream
- Kafka consumer fan-out for live map updates
- Separate persistence processor for location history
- Leaflet map with live markers and user labels
- Marker updates when new location events arrive
- Live movement of other users on the map
- Basic handling for invalid payloads, disconnects, duplicates, and stale users
- Minimal Vercel-like black-and-white UI with square corners and no gradients

## Tech Stack

- Node.js
- Express 5
- Socket.IO
- KafkaJS
- Leaflet
- Native browser geolocation
- Session cookies for demo auth

## Architecture

```mermaid
flowchart LR
	A[Login Page] --> B[Session Cookie]
	B --> C[Map Page]
	C --> D[Browser Geolocation]
	D --> E[Socket.IO client event]
	E --> F[Express / Socket.IO server]
	F --> G[Kafka topic: location-updates]
	G --> H[Socket consumer group]
	G --> I[Database processor consumer group]
	H --> J[Broadcast live map updates]
	I --> K[Persist or simulate history]
	J --> C
```

## How It Works

### Authentication

The app starts on the login page. Users can:

- click the OAuth2 button if OIDC is configured
- skip OAuth and enter a username directly

Username login works immediately and is the default demo path. The chosen identity is stored in a signed session cookie and reused for socket authentication.

### Socket Identity

The Socket.IO server reads the signed session cookie during the handshake and associates every socket connection with the authenticated user.

This is important because location events should be tied to a real user identity, not just a transient socket id.

### Live Location Updates

The browser uses `navigator.geolocation.watchPosition` to keep a live location snapshot, then emits `client:location:update` at a fixed interval of 5 seconds.

The server validates the payload before publishing to Kafka. Each event includes:

- `eventId`
- `userId`
- `username`
- `provider`
- `latitude`
- `longitude`
- `accuracy`
- `sequence`
- timestamps

### Kafka Event Flow

The app uses the `location-updates` topic as the central stream.

There are two consumers:

- the Socket.IO server consumer group, which reads the topic and broadcasts `location:update` and `location:remove`
- the database processor consumer group, which writes location history to `data/location-history.ndjson`

This is the key Kafka design point in the project: the socket event path stays fast, while persistence happens separately.

### Map Rendering

The map page shows:

- the signed-in user name
- a live list of active users
- markers for each active user
- updates when a user moves

The current user's marker is labeled with their name. Other users appear live as their Kafka-backed location events arrive.

### Stale Users and Disconnects

The app handles basic cleanup:

- invalid location data is rejected
- duplicate or out-of-order events are ignored
- disconnected users are removed from the live map when possible
- stale users are pruned after a timeout if they stop sending updates

## Project Structure

```text
docker-compose.yml
index.js
database-processor.js
kafka-admin.js
kafka-client.js
public/
	index.html
	login.js
	map.js
	styles.css
views/
	map.html
.env.example
README.md
```

## Scripts

Use `pnpm` for all commands.

- `pnpm dev` - start the app server in watch mode
- `pnpm dev:server` - same as `pnpm dev`
- `pnpm dev:processor` - start the Kafka persistence consumer in watch mode
- `pnpm kafka:admin` - bootstrap the Kafka topic

## Prerequisites

- Node.js 20+ recommended
- pnpm
- Kafka running locally on `localhost:9092` or configured through `KAFKA_BROKERS`
- A browser that supports geolocation

## Setup

1. Install dependencies.
2. Start Kafka from `docker-compose.yml`.
3. Bootstrap the topic with `pnpm kafka:admin`.
4. Start the Socket.IO server with `pnpm dev:server`.
5. Start the database processor with `pnpm dev:processor`.
6. Open the login page in the browser.

### Typical local commands

```bash
pnpm install
pnpm kafka:admin
pnpm dev:server
pnpm dev:processor
```

## Environment Variables

Copy `.env.example` to your local environment and set the values you need.

| Variable | Purpose |
| --- | --- |
| `PORT` | HTTP port for the app server |
| `SESSION_SECRET` | Secret used to sign the demo session cookie |
| `KAFKA_BROKERS` | Comma-separated Kafka brokers |
| `KAFKA_CLIENT_ID` | Kafka client id |
| `OIDC_ISSUER_URL` | OIDC issuer URL |
| `OIDC_CLIENT_ID` | OIDC client id |
| `OIDC_CLIENT_SECRET` | OIDC client secret |
| `OIDC_REDIRECT_URI` | OIDC callback URL |
| `OIDC_SCOPES` | OIDC scopes |

If OIDC is not configured, the username-only path remains available.

## OIDC Auth Setup

OIDC support is optional and controlled entirely by environment variables.

When enabled, the login page shows an OAuth2 button. When not enabled, the app disables that button and directs users toward the username entry path instead.

Important note: the username path is intentionally kept because the assignment requires a skip-OAuth option and a working demo flow even when a provider is unavailable.

## Socket Event Flow

Client to server events:

- `client:location:update` - sent by the browser at intervals

Server to client events:

- `session:ready` - confirms the authenticated user on connect
- `location:snapshot` - sends the current active users when a socket connects
- `location:update` - broadcasts a live location event
- `location:remove` - removes a user from the map
- `location:error` - reports invalid or failed updates

## Kafka Event Flow

Kafka is used as the event backbone.

The producer path writes every valid socket location update to the `location-updates` topic. From there:

- one consumer group broadcasts live updates to connected clients
- one consumer group persists location history to disk

This approach keeps socket handling responsive while allowing the system to scale beyond a direct write-on-every-event design.

## Database Processor

`database-processor.js` listens to the same `location-updates` topic and writes events to `data/location-history.ndjson`.

That file is a simple NDJSON log used for demo persistence and history simulation.

Why this exists:

- direct database writes on every socket event can become expensive
- Kafka lets you buffer and fan out high-frequency location events
- one consumer can power live sockets while another handles storage

## UI Notes

The UI intentionally uses a minimal black-and-white style:

- no gradients
- no rounded corners
- clean borders and square surfaces
- simple panels that feel close to the Vercel aesthetic

The login page contains the OAuth2 path and the username skip path. The map page shows the live map, user list, status, and logout action.

## Runtime Notes

- The app reads session data from signed cookies.
- The server validates location payloads before publishing to Kafka.
- Duplicate or stale events are ignored.
- Users who stop updating eventually disappear from the live map.
- If the requested `PORT` is already in use, the server may start on the next available port.

## Demo Video

YouTube unlisted link: add your demo video URL here.

The demo should show:

- login / authentication flow
- location permission flow
- live location updates on the map
- two browser windows or two users updating in real time
- Kafka, socket, auth, and map flow explanation

## Submission Links

- Public GitHub repository: add link here
- YouTube unlisted demo video: add link here
- Live deployed link: add link here if available

## Assumptions and Limitations

- OAuth2 / OIDC requires a configured provider.
- The persistence layer is a file-based NDJSON log instead of a production database.
- This is a demo auth system, not a full security-hardened identity implementation.
- Geolocation depends on browser permission.
- Kafka and the app server must both be running for live updates to work.

## Troubleshooting

### The map does not show my location

- Make sure geolocation permission is allowed in the browser.
- Confirm you are logged in.
- Check that the Socket.IO server and Kafka are running.
- Verify the browser is open on the live map page, not the login page.

### No live updates appear

- Confirm the server is connected to Kafka.
- Confirm the database processor is running separately.
- Make sure the browser tab stays open long enough to send interval updates.

### OAuth2 button is disabled

- Set the OIDC environment variables.
- If you do not have provider credentials, use the username-only path instead.

## License

No license has been specified yet.
import crypto from "node:crypto"
import http from "node:http"
import net from "node:net"
import path from "node:path"
import express from "express"
import { Server } from "socket.io"
import { fileURLToPath } from "node:url"
import { kafkaclient } from "./kafka-client.js"

const __filename = fileURLToPath(import.meta.url)
const __dirname = path.dirname(__filename)
const publicDir = path.resolve(__dirname, "public")
const viewsDir = path.resolve(__dirname, "views")
const sessionSecret = process.env.SESSION_SECRET || "dev-session-secret"
let port = Number(process.env.PORT || 3000)
const mapPagePath = path.join(viewsDir, "map.html")

const oidcIssuerUrl = process.env.OIDC_ISSUER_URL || ""
const oidcClientId = process.env.OIDC_CLIENT_ID || ""
const oidcClientSecret = process.env.OIDC_CLIENT_SECRET || ""
const oidcScopes = (process.env.OIDC_SCOPES || "openid profile email").trim()

const activeLocations = new Map()
const seenEventIds = new Map()
const latestSequenceByUserId = new Map()
const socketsByUserId = new Map()
const oauthTransactions = new Map()

const oidcEnabled = Boolean(oidcIssuerUrl && oidcClientId && oidcClientSecret)

async function isPortAvailable(candidatePort) {
  return new Promise((resolve) => {
    const tester = net.createServer()

    tester.unref()
    tester.once("error", () => resolve(false))
    tester.once("listening", () => {
      tester.close(() => resolve(true))
    })
    tester.listen(candidatePort)
  })
}

async function findAvailablePort(startPort) {
  let candidatePort = startPort

  while (!(await isPortAvailable(candidatePort))) {
    candidatePort += 1
  }

  return candidatePort
}

function getOidcRedirectUri() {
  return process.env.OIDC_REDIRECT_URI || `http://localhost:${port}/auth/oidc/callback`
}

function base64UrlEncode(value) {
  return Buffer.from(value).toString("base64url")
}

function base64UrlDecode(value) {
  return Buffer.from(value, "base64url").toString("utf8")
}

function signPayload(payload) {
  return crypto.createHmac("sha256", sessionSecret).update(payload).digest("base64url")
}

function createSessionCookie(user) {
  const payload = base64UrlEncode(JSON.stringify(user))
  const signature = signPayload(payload)
  return `session=${payload}.${signature}; HttpOnly; Path=/; SameSite=Lax`
}

function clearSessionCookie() {
  return "session=; HttpOnly; Path=/; SameSite=Lax; Max-Age=0"
}

function parseCookies(cookieHeader = "") {
  return Object.fromEntries(
    cookieHeader
      .split(";")
      .map((part) => part.trim())
      .filter(Boolean)
      .map((part) => {
        const index = part.indexOf("=")
        if (index === -1) {
          return [part, ""]
        }
        return [part.slice(0, index), decodeURIComponent(part.slice(index + 1))]
      }),
  )
}

function readSessionFromCookie(cookieHeader) {
  const cookies = parseCookies(cookieHeader)
  const rawSession = cookies.session

  if (!rawSession) {
    return null
  }

  const separatorIndex = rawSession.lastIndexOf(".")
  if (separatorIndex === -1) {
    return null
  }

  const payload = rawSession.slice(0, separatorIndex)
  const signature = rawSession.slice(separatorIndex + 1)
  const expectedSignature = signPayload(payload)

  if (signature.length !== expectedSignature.length) {
    return null
  }

  if (!crypto.timingSafeEqual(Buffer.from(signature), Buffer.from(expectedSignature))) {
    return null
  }

  try {
    return JSON.parse(base64UrlDecode(payload))
  } catch {
    return null
  }
}

function getUserFromRequest(req) {
  return readSessionFromCookie(req.headers.cookie)
}

function createUserSession({ userId, username, provider }) {
  return {
    userId,
    username,
    provider,
  }
}

function normalizeUsername(username) {
  return username
    .trim()
    .replace(/\s+/g, " ")
    .slice(0, 40)
}

function slugify(value) {
  return value
    .toLowerCase()
    .trim()
    .replace(/[^a-z0-9]+/g, "-")
    .replace(/^-+|-+$/g, "")
}

function validateLocationPayload(payload) {
  if (!payload || typeof payload !== "object") {
    return { valid: false, message: "Location payload is missing." }
  }

  const latitude = Number(payload.latitude)
  const longitude = Number(payload.longitude)

  if (!Number.isFinite(latitude) || !Number.isFinite(longitude)) {
    return { valid: false, message: "Location coordinates are invalid." }
  }

  if (latitude < -90 || latitude > 90 || longitude < -180 || longitude > 180) {
    return { valid: false, message: "Location coordinates are out of range." }
  }

  const sequence = Number(payload.sequence)
  if (!Number.isInteger(sequence) || sequence < 1) {
    return { valid: false, message: "Location sequence is invalid." }
  }

  if (typeof payload.eventId !== "string" || payload.eventId.length < 8) {
    return { valid: false, message: "Location event id is invalid." }
  }

  return {
    valid: true,
    latitude,
    longitude,
    sequence,
    eventId: payload.eventId,
    accuracy: Number.isFinite(Number(payload.accuracy)) ? Number(payload.accuracy) : null,
    capturedAt: Number.isFinite(Number(payload.capturedAt)) ? Number(payload.capturedAt) : Date.now(),
  }
}

function pruneEventCache() {
  const now = Date.now()
  const ttl = 10 * 60 * 1000

  for (const [eventId, timestamp] of seenEventIds.entries()) {
    if (now - timestamp > ttl) {
      seenEventIds.delete(eventId)
    }
  }
}

function removeStaleLocations(io) {
  const now = Date.now()
  const ttl = 90 * 1000

  for (const [userId, location] of activeLocations.entries()) {
    if (now - location.updatedAt > ttl) {
      activeLocations.delete(userId)
      latestSequenceByUserId.delete(userId)
      io.emit("location:remove", {
        userId,
        username: location.username,
        reason: "stale",
      })
    }
  }
}

function trackSocketForUser(userId, socketId) {
  const socketIds = socketsByUserId.get(userId) || new Set()
  socketIds.add(socketId)
  socketsByUserId.set(userId, socketIds)
}

function untrackSocketForUser(userId, socketId) {
  const socketIds = socketsByUserId.get(userId)
  if (!socketIds) {
    return false
  }

  socketIds.delete(socketId)
  if (socketIds.size === 0) {
    socketsByUserId.delete(userId)
    return true
  }

  return false
}

function buildLocationSnapshot() {
  return Array.from(activeLocations.values()).sort((left, right) => left.username.localeCompare(right.username))
}

async function fetchOidcDiscovery() {
  const discoveryUrl = new URL("/.well-known/openid-configuration", oidcIssuerUrl).toString()
  const response = await fetch(discoveryUrl)
  if (!response.ok) {
    throw new Error(`OIDC discovery failed with status ${response.status}`)
  }
  return response.json()
}

function createAuthState() {
  const state = crypto.randomUUID()
  const nonce = crypto.randomUUID()
  oauthTransactions.set(state, {
    nonce,
    createdAt: Date.now(),
  })
  return { state, nonce }
}

function consumeAuthState(state) {
  const transaction = oauthTransactions.get(state)
  if (!transaction) {
    return null
  }

  oauthTransactions.delete(state)
  if (Date.now() - transaction.createdAt > 10 * 60 * 1000) {
    return null
  }

  return transaction
}

async function exchangeOidcCode(code) {
  const discovery = await fetchOidcDiscovery()
  const tokenResponse = await fetch(discovery.token_endpoint, {
    method: "POST",
    headers: {
      "Content-Type": "application/x-www-form-urlencoded",
    },
    body: new URLSearchParams({
      grant_type: "authorization_code",
      code,
      client_id: oidcClientId,
      client_secret: oidcClientSecret,
      redirect_uri: oidcRedirectUri,
    }),
  })

  if (!tokenResponse.ok) {
    const errorBody = await tokenResponse.text()
    throw new Error(`OIDC token exchange failed: ${errorBody}`)
  }

  const tokenPayload = await tokenResponse.json()
  if (discovery.userinfo_endpoint && tokenPayload.access_token) {
    const userinfoResponse = await fetch(discovery.userinfo_endpoint, {
      headers: {
        Authorization: `Bearer ${tokenPayload.access_token}`,
      },
    })

    if (userinfoResponse.ok) {
      return userinfoResponse.json()
    }
  }

  if (tokenPayload.id_token) {
    const parts = tokenPayload.id_token.split(".")
    if (parts.length >= 2) {
      return JSON.parse(Buffer.from(parts[1], "base64url").toString("utf8"))
    }
  }

  throw new Error("OIDC provider did not return user profile data.")
}

function buildOidcUsername(profile) {
  const usernameCandidate =
    profile.preferred_username || profile.username || profile.email || profile.name || profile.sub || "oidc-user"
  return normalizeUsername(usernameCandidate)
}

async function main() {
  port = await findAvailablePort(port)

  const app = express()
  const server = http.createServer(app)
  const io = new Server(server)

  app.use(express.json())
  app.use(express.urlencoded({ extended: false }))
  app.use(express.static(publicDir))

  app.get("/", (req, res) => {
    if (getUserFromRequest(req)) {
      res.redirect("/map")
      return
    }

    res.sendFile(path.join(publicDir, "index.html"))
  })

  app.get("/auth/config", (req, res) => {
    res.json({
      oidcEnabled,
    })
  })

  app.get("/auth/me", (req, res) => {
    const user = getUserFromRequest(req)
    if (!user) {
      res.status(401).json({ error: "Not authenticated" })
      return
    }

    res.json({ user })
  })

  app.post("/auth/username", (req, res) => {
    const username = normalizeUsername(String(req.body?.username || ""))

    if (!username) {
      res.status(400).json({ error: "Username is required." })
      return
    }

    const user = createUserSession({
      userId: `username:${slugify(username) || crypto.randomUUID()}`,
      username,
      provider: "username",
    })

    res.setHeader("Set-Cookie", createSessionCookie(user))
    res.json({ user })
  })

  app.get("/auth/oidc/start", async (req, res) => {
    if (!oidcEnabled) {
      res.status(400).send("OIDC is not configured. Use the username login path or set the OIDC environment variables.")
      return
    }

    try {
      const discovery = await fetchOidcDiscovery()
      const { state, nonce } = createAuthState()
      const authUrl = new URL(discovery.authorization_endpoint)
      authUrl.searchParams.set("response_type", "code")
      authUrl.searchParams.set("client_id", oidcClientId)
      authUrl.searchParams.set("redirect_uri", getOidcRedirectUri())
      authUrl.searchParams.set("scope", oidcScopes)
      authUrl.searchParams.set("state", state)
      authUrl.searchParams.set("nonce", nonce)

      res.redirect(authUrl.toString())
    } catch (error) {
      console.error("OIDC start failed:", error)
      res.status(500).send("Unable to start OIDC login.")
    }
  })

  app.get("/auth/oidc/callback", async (req, res) => {
    try {
      const code = String(req.query.code || "")
      const state = String(req.query.state || "")
      const transaction = consumeAuthState(state)

      if (!code || !transaction) {
        res.status(400).send("Invalid OIDC callback.")
        return
      }

      const profile = await exchangeOidcCode(code)
      const username = buildOidcUsername(profile)
      const user = createUserSession({
        userId: `oidc:${profile.sub || crypto.randomUUID()}`,
        username,
        provider: "oidc",
      })

      res.setHeader("Set-Cookie", createSessionCookie(user))
      res.redirect("/map")
    } catch (error) {
      console.error("OIDC callback failed:", error)
      res.status(500).send("OIDC sign-in failed.")
    }
  })

  app.post("/auth/logout", (req, res) => {
    res.setHeader("Set-Cookie", clearSessionCookie())
    res.json({ ok: true })
  })

  app.get("/map", (req, res) => {
    const user = getUserFromRequest(req)
    if (!user) {
      res.redirect("/")
      return
    }

    res.sendFile(path.join(viewsDir, "map.html"))
  })

  app.get("/health", (req, res) => {
    res.json({ ok: true })
  })

  const kafkaProducer = kafkaclient.producer()
  await kafkaProducer.connect()

  const kafkaConsumer = kafkaclient.consumer({
    groupId: `socket-server-${port}`,
  })
  await kafkaConsumer.connect()
  await kafkaConsumer.subscribe({
    topic: "location-updates",
    fromBeginning: true,
  })

  kafkaConsumer.run({
    eachMessage: async ({ message, heartbeat }) => {
      if (!message.value) {
        await heartbeat()
        return
      }

      let event
      try {
        event = JSON.parse(message.value.toString())
      } catch (error) {
        console.error("Invalid Kafka event:", error)
        await heartbeat()
        return
      }

      if (!event.eventId || seenEventIds.has(event.eventId)) {
        await heartbeat()
        return
      }

      seenEventIds.set(event.eventId, Date.now())

      const previousSequence = latestSequenceByUserId.get(event.userId) || 0
      if (Number(event.sequence) <= previousSequence) {
        await heartbeat()
        return
      }

      latestSequenceByUserId.set(event.userId, Number(event.sequence))
      activeLocations.set(event.userId, {
        ...event,
        updatedAt: Date.now(),
      })

      io.emit("location:update", {
        ...event,
        updatedAt: Date.now(),
      })

      await heartbeat()
    },
  })

  io.use((socket, next) => {
    const user = readSessionFromCookie(socket.request.headers.cookie)
    if (!user) {
      next(new Error("unauthorized"))
      return
    }

    socket.data.user = user
    next()
  })

  io.on("connection", (socket) => {
    const user = socket.data.user
    trackSocketForUser(user.userId, socket.id)

    socket.emit("location:snapshot", buildLocationSnapshot())
    socket.emit("session:ready", { user })

    socket.on("client:location:update", async (locationData, acknowledgement) => {
      const validation = validateLocationPayload(locationData)

      if (!validation.valid) {
        socket.emit("location:error", { message: validation.message })
        if (typeof acknowledgement === "function") {
          acknowledgement({ ok: false, error: validation.message })
        }
        return
      }

      const event = {
        eventId: validation.eventId,
        type: "location:update",
        userId: user.userId,
        username: user.username,
        provider: user.provider,
        latitude: validation.latitude,
        longitude: validation.longitude,
        accuracy: validation.accuracy,
        sequence: validation.sequence,
        socketId: socket.id,
        capturedAt: validation.capturedAt,
        receivedAt: Date.now(),
      }

      const previousSequence = latestSequenceByUserId.get(user.userId) || 0
      if (validation.sequence <= previousSequence) {
        if (typeof acknowledgement === "function") {
          acknowledgement({ ok: true, duplicate: true })
        }
        return
      }

      try {
        await kafkaProducer.send({
          topic: "location-updates",
          messages: [
            {
              key: user.userId,
              value: JSON.stringify(event),
            },
          ],
        })

        if (typeof acknowledgement === "function") {
          acknowledgement({ ok: true })
        }
      } catch (error) {
        console.error("Failed to publish Kafka event:", error)
        socket.emit("location:error", { message: "Failed to publish location update." })
        if (typeof acknowledgement === "function") {
          acknowledgement({ ok: false, error: "Failed to publish location update." })
        }
      }
    })

    socket.on("disconnect", () => {
      const shouldRemove = untrackSocketForUser(user.userId, socket.id)
      console.log(`Socket: ${socket.id} disconnected (${user.username})`)

      if (shouldRemove && activeLocations.has(user.userId)) {
        const location = activeLocations.get(user.userId)
        activeLocations.delete(user.userId)
        latestSequenceByUserId.delete(user.userId)

        io.emit("location:remove", {
          userId: user.userId,
          username: location.username,
          reason: "disconnect",
        })
      }
    })
  })

  setInterval(() => {
    pruneEventCache()
    removeStaleLocations(io)
  }, 30_000)

  server.listen(port, () => {
    console.log(`Server is running on http://localhost:${port}`)
    console.log(`OIDC enabled: ${oidcEnabled ? "yes" : "no"}`)
  })
}

main().catch((error) => {
  console.error("Server failed to start:", error)
  process.exitCode = 1
})

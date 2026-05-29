const mapRoot = document.getElementById("map")
const currentUserLabel = document.getElementById("current-user")
const connectionStatus = document.getElementById("connection-status")
const activeCount = document.getElementById("active-count")
const logoutButton = document.getElementById("logout-button")
const userList = document.getElementById("user-list")

const markers = new Map()
const markerState = new Map()
const recentPositionByUser = new Map()

let map
let currentUser = null
let socket
let latestPosition = null
let sendSequence = 0
let intervalId = null

function escapeHtml(value) {
  return String(value)
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/\"/g, "&quot;")
    .replace(/'/g, "&#39;")
}

function setStatus(message) {
  connectionStatus.textContent = message
}

function setActiveCount() {
  activeCount.textContent = `${markers.size} active`
}

function markerIcon(username, isSelf) {
  return L.divIcon({
    className: "",
    html: `
      <div class="location-marker ${isSelf ? "location-marker--self" : ""}">
        <span class="location-marker__name">${escapeHtml(username)}</span>
        <span class="location-marker__dot"></span>
      </div>
    `,
    iconSize: [0, 0],
    iconAnchor: [0, 0],
  })
}

function formatCoordinates(latitude, longitude) {
  return `${latitude.toFixed(5)}, ${longitude.toFixed(5)}`
}

function renderUserList() {
  const entries = Array.from(markerState.values()).sort((left, right) => left.username.localeCompare(right.username))

  if (entries.length === 0) {
    userList.innerHTML = '<div class="empty-state">Waiting for live location updates.</div>'
    setActiveCount()
    return
  }

  userList.innerHTML = entries
    .map((entry) => {
      const isSelf = Boolean(currentUser && entry.userId === currentUser.userId)
      return `
        <article class="list-item">
          <div class="list-item__title">
            <span>${escapeHtml(entry.username)}${isSelf ? " · you" : ""}</span>
            <span>${isSelf ? "self" : "live"}</span>
          </div>
          <div class="list-item__meta">${formatCoordinates(entry.latitude, entry.longitude)}</div>
          <div class="list-item__meta">Updated ${new Date(entry.updatedAt).toLocaleTimeString()}</div>
        </article>
      `
    })
    .join("")

  setActiveCount()
}

function upsertMarker(event) {
  if (typeof event.latitude !== "number" || typeof event.longitude !== "number") {
    return
  }

  const isSelf = Boolean(currentUser && event.userId === currentUser.userId)
  const existingMarker = markers.get(event.userId)
  const marker = existingMarker || L.marker([event.latitude, event.longitude], {
    icon: markerIcon(event.username, isSelf),
    keyboard: false,
    riseOnHover: true,
  }).addTo(map)

  marker.setLatLng([event.latitude, event.longitude])
  marker.setIcon(markerIcon(event.username, isSelf))

  markers.set(event.userId, marker)
  markerState.set(event.userId, {
    ...event,
    updatedAt: event.updatedAt || Date.now(),
  })
  recentPositionByUser.set(event.userId, [event.latitude, event.longitude])

  if (isSelf) {
    map.setView([event.latitude, event.longitude], Math.max(map.getZoom(), 14), {
      animate: true,
    })
  }

  renderUserList()
}

function removeMarker(userId) {
  const marker = markers.get(userId)
  if (marker) {
    marker.remove()
    markers.delete(userId)
  }

  markerState.delete(userId)
  recentPositionByUser.delete(userId)
  renderUserList()
}

async function loadCurrentUser() {
  const response = await fetch("/auth/me")
  if (!response.ok) {
    window.location.href = "/"
    return null
  }

  const payload = await response.json()
  currentUser = payload.user
  currentUserLabel.textContent = `${currentUser.username}`
  return currentUser
}

function startLocationTracking() {
  if (!navigator.geolocation) {
    setStatus("Geolocation is not supported in this browser.")
    return
  }

  setStatus("Waiting for location permission...")

  navigator.geolocation.watchPosition(
    (position) => {
      latestPosition = {
        latitude: position.coords.latitude,
        longitude: position.coords.longitude,
        accuracy: position.coords.accuracy,
      }
      setStatus("Location permission granted.")
    },
    (error) => {
      setStatus(error.message || "Unable to read your location.")
    },
    {
      enableHighAccuracy: true,
      maximumAge: 0,
      timeout: 15000,
    },
  )

  intervalId = window.setInterval(() => {
    if (!latestPosition || !socket?.connected) {
      return
    }

    socket.emit(
      "client:location:update",
      {
        eventId: crypto.randomUUID(),
        sequence: ++sendSequence,
        latitude: latestPosition.latitude,
        longitude: latestPosition.longitude,
        accuracy: latestPosition.accuracy,
        capturedAt: Date.now(),
      },
      (acknowledgement) => {
        if (acknowledgement?.ok === false) {
          setStatus(acknowledgement.error || "Location update rejected.")
        }
      },
    )
  }, 5000)
}

function connectSocket() {
  socket = io({
    transports: ["websocket", "polling"],
  })

  socket.on("connect", () => {
    setStatus("Connected to the live stream.")
  })

  socket.on("connect_error", () => {
    setStatus("Socket authentication failed.")
    window.location.href = "/"
  })

  socket.on("session:ready", ({ user }) => {
    currentUser = user
    currentUserLabel.textContent = user.username
  })

  socket.on("location:snapshot", (snapshot) => {
    snapshot.forEach((event) => upsertMarker(event))
    if (!markerState.size) {
      renderUserList()
    }
  })

  socket.on("location:update", (event) => {
    upsertMarker(event)
    setStatus(`Live update from ${event.username}.`)
  })

  socket.on("location:remove", ({ userId, username }) => {
    removeMarker(userId)
    setStatus(`${username} left the live map.`)
  })

  socket.on("location:error", ({ message }) => {
    setStatus(message)
  })

  socket.on("disconnect", () => {
    setStatus("Disconnected from the live stream.")
  })
}

logoutButton.addEventListener("click", async () => {
  await fetch("/auth/logout", { method: "POST" })
  window.location.href = "/"
})

async function main() {
  await loadCurrentUser()

  map = L.map(mapRoot, {
    zoomControl: true,
  }).setView([20, 0], 3)

  L.tileLayer("https://{s}.tile.openstreetmap.org/{z}/{x}/{y}.png", {
    maxZoom: 19,
    attribution: '&copy; <a href="http://www.openstreetmap.org/copyright">OpenStreetMap</a>',
  }).addTo(map)

  connectSocket()
  startLocationTracking()
  renderUserList()
}

main().catch((error) => {
  console.error(error)
  setStatus("Unable to load the map.")
})
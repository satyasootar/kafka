const oauthButton = document.getElementById("oauth-button")
const skipOauthButton = document.getElementById("skip-oauth-button")
const usernameForm = document.getElementById("username-form")
const usernameInput = document.getElementById("username-input")
const authNote = document.getElementById("auth-note")
const authMessage = document.getElementById("auth-message")

function setMessage(message, state = "neutral") {
  authMessage.textContent = message
  authMessage.dataset.state = state
}

async function loadAuthConfig() {
  const response = await fetch("/auth/config")
  const config = await response.json()

  if (!config.oidcEnabled) {
    oauthButton.setAttribute("aria-disabled", "true")
    oauthButton.classList.add("is-disabled")
    oauthButton.textContent = "OAuth2 unavailable in this environment"
    oauthButton.href = "#"
    authNote.textContent = "Username sign-in is ready now. Set OIDC environment variables to enable OAuth2."
  } else {
    authNote.textContent = "OAuth2 is enabled. You can still skip it and use a username for the demo."
  }
}

async function loadCurrentUser() {
  const response = await fetch("/auth/me")
  if (response.ok) {
    window.location.href = "/map"
  }
}

usernameForm.addEventListener("submit", async (event) => {
  event.preventDefault()
  const username = usernameInput.value.trim()

  if (!username) {
    setMessage("Enter a username to continue.", "error")
    return
  }

  setMessage("Signing you in...")

  const response = await fetch("/auth/username", {
    method: "POST",
    headers: {
      "Content-Type": "application/json",
    },
    body: JSON.stringify({ username }),
  })

  const payload = await response.json()

  if (!response.ok) {
    setMessage(payload.error || "Unable to sign in.", "error")
    return
  }

  window.location.href = "/map"
})

skipOauthButton.addEventListener("click", () => {
  usernameInput.focus()
  usernameInput.select()
})

if (oauthButton) {
  oauthButton.addEventListener("click", (event) => {
    if (oauthButton.getAttribute("aria-disabled") === "true") {
      event.preventDefault()
      usernameInput.focus()
      return
    }
    setMessage("Redirecting to the OAuth2 provider...")
  })
}

loadAuthConfig().catch(() => {
  authNote.textContent = "Username sign-in is available. OAuth2 configuration could not be loaded."
})

loadCurrentUser().catch(() => {
  authNote.textContent = authNote.textContent || "Username sign-in is available."
})
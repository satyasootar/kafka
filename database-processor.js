import { appendFile, mkdir } from "node:fs/promises"
import path from "node:path"
import { fileURLToPath } from "node:url"
import { kafkaclient } from "./kafka-client.js"

const __filename = fileURLToPath(import.meta.url)
const __dirname = path.dirname(__filename)
const dataDir = path.resolve(__dirname, "data")
const historyFile = path.join(dataDir, "location-history.ndjson")

const processedEvents = new Set()

async function persistLocationEvent(event) {
  await mkdir(dataDir, { recursive: true })
  await appendFile(historyFile, `${JSON.stringify(event)}\n`, "utf8")
}

async function init() {
  const kafkaConsumer = kafkaclient.consumer({
    groupId: "database-processor",
  })

  await kafkaConsumer.connect()

  await kafkaConsumer.subscribe({
    topic: "location-updates",
    fromBeginning: true,
  })

  await kafkaConsumer.run({
    eachMessage: async ({ message, heartbeat }) => {
      if (!message.value) {
        await heartbeat()
        return
      }

      const event = JSON.parse(message.value.toString())

      if (!event.eventId || processedEvents.has(event.eventId)) {
        await heartbeat()
        return
      }

      processedEvents.add(event.eventId)
      await persistLocationEvent({
        ...event,
        processedAt: new Date().toISOString(),
      })

      console.log("[database-processor] stored location event for", event.username)
      await heartbeat()
    },
  })
}

init().catch((error) => {
  console.error("Database processor failed:", error)
  process.exitCode = 1
})
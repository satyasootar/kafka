import http from 'node:http'
import express from 'express'
import { Server } from 'socket.io'
import path from 'node:path'
import { kafkaclient } from './kafka-client'

async function main() {
    const PORT = 3000

    const app = express()
    const server = http.createServer(app)

    const io = new Server()
    io.attach(server)

    io.on("connection", (socket) => {
        console.log(`Socket: ${socket.id} connected successfully`)

        socket.on("client:location:update", (locationData) => {
            const { latitude, longitude } = locationData

            console.log(
                `Socket: ${socket.id} has location ${latitude}, ${longitude}`
            )
        })

        socket.on("disconnect", () => {
            console.log(`Socket: ${socket.id} disconnected`)
        })
    })

    app.use(express.static(path.resolve("./public")))

    app.get("/health", (req, res) => {
        res.send("server is healthy")
    })

    server.listen(PORT, () => {
        console.log(`Server is running on http://localhost:${PORT}`)
    })
}

main()
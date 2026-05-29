import http from 'node:http'
import express from 'express'
import { Server } from 'socket.io'
import path from 'node:path'

async function main(){
    const PORT = 3000

    const app = express()
    const server = http.createServer(app)
    const io = new Server()
    io.attach(server)

    app.use(express.static(path.resolve("./public")))

    app.get("/health", (req, res)=>{
        res.send("server is healthy")
    })

    server.listen(PORT, ()=>{
        console.log(`Server is running on port: http://localhost:${PORT}`);
    })
}

main()
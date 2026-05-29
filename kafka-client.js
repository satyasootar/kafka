import { Kafka } from "kafkajs";

const brokers = (process.env.KAFKA_BROKERS || "localhost:9092")
    .split(",")
    .map((broker) => broker.trim())
    .filter(Boolean)

export const kafkaclient = new Kafka({
        clientId: process.env.KAFKA_CLIENT_ID || "chaicode",
        brokers,
})
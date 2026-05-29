import { Kafka } from "kafkajs";

export const kafkaclient = new Kafka({
    clientId: 'chaicode',
    brokers: ["localhost:9092"]
})
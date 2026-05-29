import { kafkaclient } from "./kafka-client";

async function setup(){
    const admin = kafkaclient.admin()
    console.log("Kafka admin connecting...");
    await admin.connect()
    console.log(`Kafka connected sucessfully`);

    await admin.createTopics({
        topics: [{topic: 'location-updates', numPartitions: 2}]
    });

    await admin.disconnect()
}
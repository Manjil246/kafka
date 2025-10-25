import { Kafka } from "kafkajs";

const kafka = new Kafka({
  clientId: "order-service",
  brokers: ["localhost:9094", "localhost:9095", "localhost:9096"],
});

const consumer = kafka.consumer({ groupId: "order-service" });
const producer = kafka.producer();

const run = async () => {
  try {
    await producer.connect();
    await consumer.connect();
    await consumer.subscribe({
      topics: ["payment-successful"],
      fromBeginning: true,
    });

    await consumer.run({
      eachMessage: async ({ topic, partition, message }) => {
        const value = message.value.toString();
        const { userId, cart } = JSON.parse(value);

        // TODO: Create order in DB
        const dummyOrderId = "8764378";

        console.log(
          `Order Consumer: Order created userid: ${userId} order id ${dummyOrderId}`
        );

        await producer.send({
          topic: "order-successful",
          messages: [
            { value: JSON.stringify({ userId, orderId: dummyOrderId }) },
          ],
        });
      },
    });
  } catch (error) {
    console.log("Error ", error);
  }
};

// Graceful shutdown
process.on("SIGINT", async () => {
  console.log("Disconnecting consumer...");
  await consumer.disconnect();
  await producer.disconnect();
  process.exit(0);
});

run();

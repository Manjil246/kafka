import { Kafka } from "kafkajs";

const kafka = new Kafka({
  clientId: "analytic-service",
  brokers: ["localhost:9094","localhost:9095","localhost:9096"],
});

const consumer = kafka.consumer({ groupId: "analytic-service" });

const run = async () => {
  try {
    await consumer.connect();
    await consumer.subscribe({
      topics: ["payment-successful", "order-successful", "email-successful"],
      fromBeginning: true,
    });

    await consumer.run({
      eachMessage: async ({ topic, partition, message }) => {
        switch (topic) {
          case "payment-successful":
            {
              const value = message.value.toString();
              const { userId, cart } = JSON.parse(value);
              const totalPrice = cart.reduce(
                (acc, item) => acc + item.price,
                0
              );
              console.log(
                `Analytic consumer: User ${userId} paid ${totalPrice}`
              );
            }
            break;
          case "order-successful":
            {
              const value = message.value.toString();
              const { userId, orderId } = JSON.parse(value);
              console.log(
                `Analytic consumer:Order created: User ${userId} Orderid: ${orderId}`
              );
            }
            break;
          case "email-successful":
            {
              const value = message.value.toString();
              const { userId, emailId } = JSON.parse(value);
              console.log(
                `Analytic consumer:Email created: User ${userId} EmaidId: ${emailId}`
              );
            }
            break;
          default:
            break;
        }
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
  process.exit(0);
});

run();

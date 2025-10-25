import express from "express";
import cors from "cors";
import { Kafka } from "kafkajs";

const app = express();

app.use(
  cors({
    origin: "http://localhost:3000",
  })
);

app.use(express.json());

const kafka = new Kafka({
  clientId: "kafka-service",
  brokers: ["localhost:9094", "localhost:9095", "localhost:9096"],
});

const producer = kafka.producer();

const connectToKafka = async () => {
  try {
    await producer.connect();
    console.log("Producer Connected");
  } catch (error) {
    console.log("Error connecting to Kafka", err);
  }
};

app.post("/payment-service", async (req, res) => {
  console.log("Body", req.body);
  const { cart } = req.body;

  //    Assume that we get the cookie and decrypt the user id
  const userId = "123";

  // TODO: Payment
  console.log("API endpoint hit");
  console.log("Cart", cart);

  // KAFka
  await producer.send({
    topic: "payment-successful",
    messages: [{ value: JSON.stringify({ userId, cart }) }],
  });

  return res.status(200).send("Payment Successful");
});

// Graceful shutdown
process.on("SIGINT", async () => {
  console.log("Disconnecting consumer...");
  await producer.disconnect();
  process.exit(0);
});

app.use((err, req, res, next) => {
  res.status(err.status || 500).send(err.message);
});

app.listen(8000, () => {
  connectToKafka();
  console.log("Payment service running on port 8000");
});

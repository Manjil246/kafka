# Kafka Microservices E-commerce System

This project demonstrates a microservices architecture using Apache Kafka for event-driven communication. The system simulates an e-commerce order processing flow with multiple services communicating through Kafka topics.

## 🏗️ Architecture Overview

The system consists of 5 microservices:

1. **Payment Service** - REST API that processes payments and publishes events
2. **Order Service** - Consumes payment events and creates orders
3. **Email Service** - Consumes order events and sends confirmation emails
4. **Analytic Service** - Consumes all events for analytics and monitoring
5. **Kafka Admin** - Creates necessary Kafka topics

## 📋 Prerequisites

- Docker and Docker Compose
- Node.js (v14 or higher)
- npm or yarn

## 🏗️ Project Structure

```
kafka/
├── docker-compose.yml          # Kafka infrastructure
├── README.md                   # This file
└── services/
    ├── kafka/
    │   ├── admin.js           # Topic creation script
    │   └── package.json
    ├── payment-service/        # REST API for payments
    ├── order-service/          # Order processing
    ├── email-service/         # Email notifications
    └── analytic-service/      # Analytics and monitoring
```

## 🚀 Quick Start

### 1. Start Kafka Infrastructure

First, start the Kafka cluster and Kafka UI:

```bash
docker-compose up -d
```

This will start:
- 3 Kafka brokers (ports 9094, 9095, 9096)
- Kafka UI for monitoring (port 8080)

### 2. Create Kafka Topics

Run the admin script to create the required topics:

```bash
cd services/kafka
npm install
node admin.js
```

This creates the following topics:
- `payment-successful`
- `order-successful`
- `email-successful`

### 3. Install Dependencies

Install dependencies for all services:

```bash
# Payment Service
cd services/payment-service
npm install

# Order Service
cd services/order-service
npm install

# Email Service
cd services/email-service
npm install

# Analytic Service
cd services/analytic-service
npm install
```

### 4. Start All Services

Open separate terminal windows and start each service:

**Terminal 1 - Payment Service:**
```bash
cd services/payment-service
node index.js
```

**Terminal 2 - Order Service:**
```bash
cd services/order-service
node index.js
```

**Terminal 3 - Email Service:**
```bash
cd services/email-service
node index.js
```

**Terminal 4 - Analytic Service:**
```bash
cd services/analytic-service
node index.js
```

## 🖥️ Accessing the UI

### Kafka UI
- **URL:** http://localhost:8080
- **Purpose:** Monitor Kafka topics, messages, and cluster health
- **Features:**
  - View all topics and their partitions
  - Browse messages in real-time
  - Monitor consumer groups
  - View cluster metrics

## 🧪 Testing the System

### 1. Test Payment Processing

Send a POST request to the payment service:

```bash
curl -X POST http://localhost:8000/payment-service \
  -H "Content-Type: application/json" \
  -d '{
    "cart": [
      {"id": 1, "name": "Laptop", "price": 999.99},
      {"id": 2, "name": "Mouse", "price": 29.99}
    ]
  }'
```

### 2. Expected Flow

When you send the payment request, you should see the following sequence in your terminal windows:

1. **Payment Service** logs: "Payment Successful"
2. **Order Service** logs: "Order Consumer: Order created userid: 123 order id 8764378"
3. **Email Service** logs: "Email consumer: Email sent to the user id 123"
4. **Analytic Service** logs:
   - "Analytic consumer: User 123 paid 1029.98"
   - "Analytic consumer: Order created: User 123 Orderid: 8764378"
   - "Analytic consumer: Email created: User 123 EmaidId: 973823"

### 3. Monitor in Kafka UI

1. Open http://localhost:8080
2. Navigate to "Topics" to see the created topics
3. Click on any topic to view messages
4. Check "Consumer Groups" to see active consumers

## 📊 Event Flow

```
Payment Request → Payment Service → payment-successful topic
                                      ↓
Order Service ← payment-successful topic → order-successful topic
                                      ↓
Email Service ← order-successful topic → email-successful topic
                                      ↓
Analytic Service ← [all topics] (monitoring)
```

## 🔧 Configuration

### Kafka Brokers
The system uses 3 Kafka brokers for high availability:
- Broker 1: localhost:9094
- Broker 2: localhost:9095  
- Broker 3: localhost:9096

### Service Ports
- Payment Service: 8000
- Kafka UI: 8080

## 🛠️ Development

### Adding New Services

1. Create a new service directory
2. Install `kafkajs` dependency
3. Configure Kafka client with broker addresses
4. Implement producer/consumer logic
5. Add to docker-compose.yml if needed

### Adding New Topics

1. Update `services/kafka/admin.js` to include new topic
2. Run the admin script to create the topic
3. Update services to produce/consume from the new topic

## 🐛 Troubleshooting

### Common Issues

1. **Services can't connect to Kafka**
   - Ensure Docker containers are running: `docker ps`
   - Check if ports 9094-9096 are available
   - Restart Kafka: `docker-compose restart`

2. **Topics not created**
   - Run `node admin.js` in the kafka service directory
   - Check Kafka UI to verify topics exist

3. **Messages not flowing**
   - Verify all services are running
   - Check consumer group status in Kafka UI
   - Look for error messages in service logs

### Useful Commands

```bash
# Check running containers
docker ps

# View Kafka logs
docker logs kafka-broker-1

# Restart all services
docker-compose restart

# Stop all services
docker-compose down
```

## 📝 Notes

- This is a demo system with dummy data (hardcoded user IDs, order IDs, etc.)
- Services use graceful shutdown handling (Ctrl+C)
- All services are configured for local development
- The system demonstrates event-driven architecture patterns

## 🔄 Next Steps

- Add database persistence
- Implement proper error handling
- Add authentication and authorization
- Create a frontend application
- Add monitoring and logging
- Implement retry mechanisms
- Add unit tests

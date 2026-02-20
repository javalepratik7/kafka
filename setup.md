# Apache Kafka with Node.js Implementation Guide

## 📋 Prerequisites
- Docker installed on your system
- Node.js installed
- Basic understanding of JavaScript/Node.js

## 🚀 Step-by-Step Implementation Guide

### Step 1: Start Kafka using Docker

First, let's start a Kafka container using the following command:

```bash
docker run -d \
  --name kafka \
  -p 9092:9092 \
  -e KAFKA_NODE_ID=1 \
  -e KAFKA_PROCESS_ROLES=broker,controller \
  -e KAFKA_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093 \
  -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://localhost:9092 \
  -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \
  -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 \
  -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
  -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
  apache/kafka:latest
```

Verify that the container is running:

```bash
docker ps
```

You should see output similar to:
```
kafka   Up   0.0.0.0:9092->9092/tcp
```

### Step 2: Initialize Node.js Project

Create a new directory and initialize your Node.js project:

```bash
mkdir kafka-nodejs-app
cd kafka-nodejs-app
npm init -y
```

### Step 3: Install Required Dependencies

Install the KafkaJS library:

```bash
npm install kafkajs
```

### Step 4: Create Project Structure

Create the following files in your project directory:
- `client.js` - Kafka client configuration
- `admin.js` - Admin client for topic management
- `producer.js` - Producer to send messages
- `consumer.js` - Consumer to receive messages

### Step 5: Configure Kafka Client

**client.js**
```javascript
const { Kafka } = require('kafkajs')

const kafka = new Kafka({
  clientId: 'my-app',
  brokers: ['localhost:9092']
})

module.exports = { kafka }
```

### Step 6: Create Admin Client to Setup Topics

**admin.js**
```javascript
const { kafka } = require('./client')

async function init() {
    const admin = kafka.admin()
    console.log("Admin connecting ....")
    await admin.connect()

    console.log("Creating topic...")
    await admin.createTopics({
        topics: [
            {
                topic: "rider-updates",
                numPartitions: 2
            }
        ]
    })

    console.log("Topic created successfully")
    await admin.disconnect()
}

init()
```

Run the admin script:
```bash
node admin.js
```

Expected output:
```
Admin connecting ....
Creating topic...
Topic created successfully
```

### Step 7: Create Producer

**producer.js**
```javascript
const { kafka } = require('./client')

async function init() {
    const producer = kafka.producer()

    console.log("Connecting producer...")
    await producer.connect()
    console.log("Producer connected successfully")

    await producer.send({
        topic: 'rider-updates',
        messages: [
            { key: 'key1', value: 'hello world', partition: 0 },
            { key: 'key2', value: 'hey hey!', partition: 1 }
        ],
    })

    console.log("Messages sent successfully")
    await producer.disconnect()
}

init()
```

Run the producer:
```bash
node producer.js
```

Expected output:
```
Connecting producer...
Producer connected successfully
Messages sent successfully
```

### Step 8: Create Consumer

**consumer.js**
```javascript
const { kafka } = require('./client')

async function init() {
    const consumer = kafka.consumer({ groupId: "rider-group" })

    await consumer.connect()
    console.log("Consumer connected")

    await consumer.subscribe({
        topic: "rider-updates",
        fromBeginning: true
    })
    console.log("Subscribed to topic")

    await consumer.run({
        eachMessage: async ({ topic, partition, message }) => {
            console.log("Topic:", topic)
            console.log("Partition:", partition)
            console.log("Message:", message.value.toString())
            console.log("---")
        }
    })
}

init()
```

Run the consumer:
```bash
node consumer.js
```

Expected output:
```
Consumer connected
Subscribed to topic
Topic: rider-updates
Partition: 0
Message: hello world
---
Topic: rider-updates
Partition: 1
Message: hey hey!
---
```

## 📁 Complete Project Structure

```
kafka-nodejs-app/
├── node_modules/
├── package.json
├── package-lock.json
├── client.js
├── admin.js
├── producer.js
└── consumer.js
```

## 🔧 Configuration Details Explained

### Kafka Docker Configuration
- **KAFKA_NODE_ID=1**: Unique ID for the Kafka broker
- **KAFKA_PROCESS_ROLES=broker,controller**: Node acts as both broker and controller
- **KAFKA_LISTENERS**: Defines listening ports (9092 for client, 9093 for controller)
- **KAFKA_ADVERTISED_LISTENERS**: How clients should connect
- **KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1**: Single replica for offsets topic (suitable for development)

### Node.js Client Configuration
- **clientId**: Identifier for the Kafka client
- **brokers**: Array of Kafka broker addresses
- **groupId**: Consumer group identifier for load balancing

## 🎯 Key Concepts Implemented

1. **Topics**: Logical channels for message categorization
2. **Partitions**: Enable parallelism and scalability
3. **Producers**: Send messages to specific topics/partitions
4. **Consumers**: Read messages from topics with group coordination
5. **Consumer Groups**: Enable load balancing across multiple consumers

## 🛠️ Useful Commands

### Stop Kafka Container
```bash
docker stop kafka
```

### Start Kafka Container
```bash
docker start kafka
```

### Remove Kafka Container
```bash
docker rm -f kafka
```

### View Kafka Logs
```bash
docker logs kafka
```

## 🔍 Troubleshooting Tips

1. **Connection Refused**: Ensure Kafka container is running (`docker ps`)
2. **Topic Already Exists**: Run `node admin.js` only once, or handle the error
3. **Messages Not Being Consumed**: Check consumer group ID and topic subscription
4. **Port Already in Use**: Change the host port mapping in docker run command

## 📚 Additional Resources

- [KafkaJS Documentation](https://kafka.js.org/)
- [Apache Kafka Documentation](https://kafka.apache.org/documentation/)
- [Docker Kafka Image](https://hub.docker.com/r/apache/kafka)

## ⚡ Quick Start Commands

```bash
# Start Kafka
docker run -d --name kafka -p 9092:9092 -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller -e KAFKA_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093 -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://localhost:9092 -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 apache/kafka:latest

# Create topic
node admin.js

# Start consumer (in one terminal)
node consumer.js

# Send messages (in another terminal)
node producer.js
```

This guide provides a complete working setup for Apache Kafka with Node.js, including all necessary code and explanations for each component.
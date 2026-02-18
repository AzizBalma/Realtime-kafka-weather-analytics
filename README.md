# Kafka Weather Streaming

Real-time weather data streaming system using Apache Kafka.

---

## Table of Contents

- [Overview](#overview)
- [System Architecture](#system-architecture)
- [Technology Stack](#technology-stack)
- [Prerequisites](#prerequisites)
- [Installation](#installation)
- [Configuration](#configuration)
- [Usage](#usage)
- [Project Structure](#project-structure)
- [Kafka Operations](#kafka-operations)
- [Troubleshooting](#troubleshooting)
- [References](#references)

---

## Overview

This project implements a complete streaming pipeline for weather data processing using Apache Kafka. It collects real-time meteorological data from the OpenWeatherMap API, publishes it to a Kafka topic, and processes it through two distinct consumers:

- **Real-time Consumer**: displays and analyzes data on the fly with temperature threshold filtering
- **Aggregator Consumer**: computes rolling averages over 60-second windows and exports to CSV

---

## System Architecture

```
┌──────────────────────┐
│ OpenWeatherMap API   │
└──────────┬───────────┘
           │ HTTP Request
           │ (10s interval)
           ▼
┌──────────────────────┐
│ Producer (Python)    │
│ - Fetch weather      │
│ - Serialize to JSON  │
│ - Publish to Kafka   │
└──────────┬───────────┘
           │
           ▼
┌──────────────────────────────────┐
│ Apache Kafka Cluster             │
│ Topic: weather-stream            │
│ Partitions: 3                    │
│ Replication Factor: 1            │
└──────────┬───────────────────────┘
           │
      ┌────┴────┐
      │          │
      ▼          ▼
┌───────────┐  ┌──────────────────────┐
│ Consumer  │  │ Consumer Aggregator   │
│ Real-time │  │ - 60s window avg      │
│           │  │ - Min/Max tracking    │
│ Filters   │  │ - CSV export          │
│ Analysis  │  │ - Statistics          │
└───────────┘  └──────────────────────┘
```

---

## Technology Stack

| Component      | Technology              | Version |
|----------------|-------------------------|---------|
| Streaming      | Apache Kafka (Confluent)| 7.5.0   |
| Coordination   | Apache ZooKeeper        | Latest  |
| Language       | Python                  | 3.9+    |
| Data Source    | OpenWeatherMap API      | 2.5     |
| Containerization| Docker & Docker Compose | Latest  |

---

## Prerequisites

- Docker Desktop (latest version)
- Python 3.9 or higher
- OpenWeatherMap API key (free tier available)
- 4GB RAM minimum
- Git

---

## Installation

### 1. Clone Repository

```bash
git clone https://github.com/your-username/kafka-weather-streaming.git
cd kafka-weather-streaming
```

### 2. Create Virtual Environment

```bash
python -m venv venv
```

**Windows:**
```bash
venv\Scripts\activate
```

**Linux/macOS:**
```bash
source venv/bin/activate
```

### 3. Install Dependencies

```bash
pip install -r requirements.txt
```

### 4. Obtain OpenWeatherMap API Key

1. Create an account at [OpenWeatherMap](https://openweathermap.org/)
2. Generate a free API key
3. Copy your API key

---

## Configuration

### 1. Configure Environment Variables

Copy the example file and edit it:

```bash
cp .env.example .env
```

Edit `.env` and add your API key:

```text
OPENWEATHER_API_KEY=your_api_key_here
CITY=Dakar
```

### 2. Start Kafka Infrastructure

```bash
docker-compose up -d
```

Verify services are running:

```bash
docker-compose ps
```

Expected output:

```
NAME          SERVICE      STATUS      PORTS
kafka         kafka        running     0.0.0.0:9092->9092/tcp
zookeeper     zookeeper    running     0.0.0.0:2181->2181/tcp
```

### 3. Create Kafka Topic (Optional)

The topic is automatically created on first message. To create it manually:

```bash
docker exec -it kafka kafka-topics --create \
  --bootstrap-server localhost:9092 \
  --topic weather-stream \
  --partitions 3 \
  --replication-factor 1
```

Verify topic creation:

```bash
docker exec -it kafka kafka-topics --list --bootstrap-server localhost:9092
```

---

## Usage

### Terminal 1: Start Producer

```bash
python producer.py
```

The producer will:
- Connect to Kafka broker
- Fetch weather data every 10 seconds
- Publish messages to `weather-stream` topic

Expected output:
```
============================================================
KAFKA PRODUCER - Weather Data Collection
============================================================
City monitored: Dakar
Kafka topic: weather-stream
Frequency: every 10 seconds

Starting data collection... (Ctrl+C to stop)

Message sent - Topic: weather-stream, Partition: 0, Offset: 1
Data: {'city': 'Dakar', 'temperature': 28.5, 'humidity': 65, 'timestamp': 1739750400}
```

### Terminal 2: Start Real-time Consumer

```bash
python consumer.py
```

The consumer will:
- Subscribe to `weather-stream` topic
- Display weather data in real-time
- Analyze temperature threshold (> 30°C)

Expected output:
```
======================================================================
KAFKA CONSUMER - Real-time Stream Processing
======================================================================
Temperature threshold: 30°C

Waiting for messages... (Ctrl+C to stop)

======================================================================
NEW MESSAGE RECEIVED
======================================================================
City        : Dakar
Temperature : 28.5°C
Humidity    : 65%
Timestamp   : 2026-02-18 10:00:00
Partition   : 0
Offset      : 1

Normal temperature
======================================================================
```

### Terminal 3: Start Aggregator Consumer

```bash
python consumer_aggregator.py
```

The aggregator will:
- Compute 60-second rolling averages
- Track min/max temperatures
- Export results to CSV file

Expected output:
```
======================================================================
KAFKA CONSUMER - Aggregation and Storage
======================================================================
Aggregation window: 60 seconds
Buffer size: 10 records
Output file: weather_aggregated.csv

Waiting for messages... (Ctrl+C to stop)

Message #1 received | Window: 1 measurements | Current avg: 28.5°C | Time elapsed: 2s
```

---

## Project Structure

```
kafka-weather-streaming/
├── producer.py                # Weather data producer
├── consumer.py                # Real-time consumer
├── consumer_aggregator.py     # Aggregation consumer
├── docker-compose.yml         # Kafka & ZooKeeper config
├── requirements.txt           # Python dependencies
├── .env.example               # Environment template
├── .env                      # Environment config (git ignored)
├── .gitignore                # Git ignore rules
└── README.md                 # Documentation
```

### Script Descriptions

| Script                     | Purpose                                      |
|----------------------------|----------------------------------------------|
| `producer.py`              | Weather data collection and publishing       |
| `consumer.py`              | Real-time filtering and temperature analysis |
| `consumer_aggregator.py`   | Statistical aggregation and CSV export       |

---

## Kafka Operations

### Topic Management

```bash
# List all topics
docker exec -it kafka kafka-topics --list --bootstrap-server localhost:9092

# Create a topic
docker exec -it kafka kafka-topics --create \
  --bootstrap-server localhost:9092 \
  --topic <topic-name> \
  --partitions 3 \
  --replication-factor 1

# Delete a topic
docker exec -it kafka kafka-topics --delete \
  --bootstrap-server localhost:9092 \
  --topic <topic-name>

# Describe a topic
docker exec -it kafka kafka-topics --describe \
  --bootstrap-server localhost:9092 \
  --topic weather-stream
```

### Message Monitoring

```bash
# Read messages from beginning
docker exec -it kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic weather-stream \
  --from-beginning

# Read only new messages
docker exec -it kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic weather-stream
```

### Consumer Group Management

```bash
# List all consumer groups
docker exec -it kafka kafka-consumer-groups \
  --bootstrap-server localhost:9092 \
  --list

# Describe consumer group
docker exec -it kafka kafka-consumer-groups \
  --bootstrap-server localhost:9092 \
  --describe \
  --group weather-consumer-group
```

### Manual Message Production

```bash
# Send messages manually
docker exec -it kafka kafka-console-producer \
  --bootstrap-server localhost:9092 \
  --topic weather-stream
```

### Stop Services

```bash
# Stop Python scripts: Press Ctrl+C in each terminal

# Stop and remove containers
docker-compose down

# Stop and remove containers + volumes
docker-compose down -v
```

---

## CSV Output Format

The aggregator generates `weather_aggregated.csv`:

```csv
city,average_temperature,timestamp,datetime,num_measurements,min_temp,max_temp
Dakar,28.35,1739750460,2026-02-18 10:01:00,6,27.8,29.1
Dakar,28.52,1739750520,2026-02-18 10:02:00,6,28.0,29.3
```

---

## Troubleshooting

| Issue                          | Solution                                               |
|--------------------------------|-------------------------------------------------------|
| Producer cannot connect        | Verify Docker is running: `docker-compose ps`         |
| API key error                  | Check your key in `.env` file                         |
| Module not found               | Activate venv: `pip install -r requirements.txt`      |
| Consumer receives no messages  | Verify producer is running and topic exists           |
| Port 9092 already in use       | Stop other services or change port in docker-compose  |

### Verify Kafka is Running

```bash
# Check containers
docker-compose ps

# Check logs
docker-compose logs kafka
```

### Verify Consumer Groups

```bash
docker exec -it kafka kafka-consumer-groups \
  --bootstrap-server localhost:9092 \
  --describe \
  --group weather-consumer-group
```

---

## Configuration Parameters

| Parameter                | Value          | Description                    |
|--------------------------|---------------|--------------------------------|
| KAFKA_BROKER             | localhost:9092 | Kafka broker address          |
| TOPIC_NAME               | weather-stream | Kafka topic name              |
| KAFKA_PARTITIONS         | 3             | Number of partitions           |
| REPLICATION_FACTOR       | 1             | Replication factor             |
| PRODUCER_INTERVAL        | 10s           | Data collection interval       |
| AGGREGATION_WINDOW       | 60s           | Aggregation window duration    |
| TEMPERATURE_THRESHOLD    | 30°C          | High temperature threshold     |

---

## References

- [Apache Kafka Documentation](https://kafka.apache.org/documentation/)
- [OpenWeatherMap API](https://openweathermap.org/api)
- [kafka-python Documentation](https://kafka-python.readthedocs.io/)
- [Docker Documentation](https://docs.docker.com/)

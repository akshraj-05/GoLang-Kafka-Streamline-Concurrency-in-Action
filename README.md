<div align="center">

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="brand/logo-dark.svg">
  <img src="brand/logo.svg" alt="Go Kafka Pipeline" width="355">
</picture>

**Read user records from Kafka, check them in concurrent Go stages, and save the valid ones to MongoDB.**

[![Go 1.21](https://img.shields.io/badge/Go-1.21-00add8)](go.mod)
[![Kafka](https://img.shields.io/badge/Kafka-Sarama-00add8)](consumer/consumer.go)
[![MongoDB](https://img.shields.io/badge/store-MongoDB-00add8)](model/model.go)
[![License: MIT](https://img.shields.io/badge/license-MIT-00add8)](LICENSE)

<a href="#quick-start">Quick start</a> ·
<a href="#screens">Screens</a> ·
<a href="#how-it-works">How it works</a> ·
<a href="#data-format">Data format</a> ·
<a href="#configuration">Configuration</a> ·
<a href="#limits">Limits</a>

</div>

<img src="docs/images/pipeline.png" alt="Terminal output of the pipeline: messages received from Kafka, users saved to MongoDB, and repeated users skipped">

## Why this project

A pipeline that takes events from a queue usually has to read them, reject bad ones and store the rest without one slow step holding up the others. This project builds that in Go: **three goroutines connected by channels**, a Kafka consumer group at the front, and a shared context that stops every stage cleanly on Ctrl+C.

## Features

| | |
|---|---|
| **Kafka consumer group** | IBM Sarama, with broker, topic and group read from `config.yaml` |
| **Concurrent stages** | Consumer, validator and writer run as goroutines linked by channels |
| **Validation** | Required fields, age above 0, and regex checks for email and mobile number |
| **No duplicate users** | Skips a record whose email or mobile number is already stored |
| **Clean shutdown** | Context cancellation, an interrupt handler and a WaitGroup |
| **Offsets after save** | A message is marked only after its record is inserted into MongoDB |
| **Sample producer** | A Python script that sends `userData.json` to the topic |

## Quick start

You need Go 1.21 or newer, Python 3 and Docker. Start in the project folder.

**1. Kafka and ZooKeeper**

```bash
docker compose up -d                  # Kafka on localhost:9092
```

**2. MongoDB**

```bash
docker run -d --name mongo -p 127.0.0.1:27017:27017 mongo:7
```

**3. Go pipeline**

```bash
go mod download
go run .                              # reads config.yaml from this folder
```

**4. Producer** (in a second terminal)

```bash
python3 -m pip install confluent-kafka
python3 producer/producer.py
```

The pipeline prints each message it receives, the reason for any rejected record and the ID of each user it saves. Press Ctrl+C to stop it.

## Screens

These come from one local run: the producer sent the 10 sample users 20 times (200 messages), then three extra records were sent by hand to show validation. In the screenshot at the top, the first 10 users are saved; from the second round on, every record is skipped as `email already registered`, so 10 were saved and 190 skipped.

### Validation and shutdown

A record with a bad email and one with a bad mobile number are rejected, a valid one is saved, and Ctrl+C stops every stage in order.

<img src="docs/images/validation.png" alt="Pipeline output: invalid email and mobile rejected, a valid user saved, then a graceful shutdown after Ctrl+C">

### What is stored

MongoDB holds 11 users: the 10 sample users and the one valid record. The rejected and duplicate messages are not stored.

<img src="docs/images/mongodb.png" alt="mongosh table of the 11 users stored in userDB.user">

## How it works

```mermaid
flowchart LR
  A[Python producer] -->|JSON messages| K[(Kafka topic: userKafka)]
  K --> B[Go consumer group]
  B -->|authCh| C[Validation]
  C -->|dataCh| D[MongoDB writer]
  D --> E[(userDB.user)]
```

`main.go` starts three goroutines and waits for an interrupt:

1. **Consumer** ([consumer/consumer.go](consumer/consumer.go)) joins the Kafka consumer group and passes each message to `authCh`.
2. **Validator** ([validate/validate.go](validate/validate.go)) decodes the JSON into a `User`, rejects records with missing or badly formatted fields, and passes the rest to `dataCh`.
3. **Writer** ([model/model.go](model/model.go)) skips users whose email or mobile number already exists, inserts new ones into `userDB.user`, and then marks the Kafka message.

On Ctrl+C the context is cancelled, each stage returns, the WaitGroup is released and the MongoDB client disconnects.

## Data format

Each Kafka message is one JSON user record:

```json
{
  "id": 1,
  "name": "Example User",
  "age": 28,
  "email": "user@example.com",
  "city": "Ahmedabad",
  "mobile": "+91 (123) 456-7890"
}
```

| Field | Rule |
|---|---|
| `name`, `email`, `city`, `mobile` | Required |
| `age` | Greater than 0 |
| `email` | Must look like `name@domain.tld` |
| `mobile` | `+<country code> (<3 digits>) <3 digits>-<4 digits>` |

## Configuration

Kafka settings live in `config.yaml`:

```yaml
broker: localhost:9092
topic: userKafka
groupID: group1
```

| Setting | Where | Default |
|---|---|---|
| Config file path | `CONFIG_PATH` environment variable | `config.yaml` in the current folder |
| MongoDB address | `main.go` | `mongodb://localhost:27017` |
| Database and collection | `model/model.go` | `userDB` / `user` |
| Producer broker and topic | `producer/producer.py` | `localhost:9092` / `userKafka` |

The producer reads `userData.json` from the repository root and sends it 20 times, so later rounds show the duplicate check at work. 20 is a loop count, not a benchmark.

## Project layout

| Path | Purpose |
|---|---|
| `main.go` | Starts the stages and handles shutdown |
| `consumer/` | Kafka consumer-group handler |
| `validate/` | Field and format checks |
| `model/` | `User` model and MongoDB storage |
| `config/` | Loads `config.yaml` |
| `producer/producer.py` | Sends sample records to Kafka |
| `docker-compose.yml` | Kafka and ZooKeeper |
| `userData.json` | Sample records |

## Limits

This is a learning project. Read these before reusing it:

- **No tests or benchmarks yet.** No throughput or latency figures are claimed.
- Rejected and duplicate messages are **not marked**, so Kafka may deliver them again after a restart.
- One error from the consumer group stops the consumer; there is **no retry or dead-letter queue**.
- The duplicate check reads and then inserts, so two copies of a user arriving at the same moment could both be saved. A unique index in MongoDB would close that gap.

## License

[MIT](LICENSE) © 2026 Akshraj Chavda.

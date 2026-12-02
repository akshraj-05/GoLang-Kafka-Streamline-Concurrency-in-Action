# Go + Kafka Stream Processing

**A small event-ingestion pipeline that consumes user records from Kafka, validates them in Go and stores accepted records in MongoDB.**

The project demonstrates a producer/consumer workflow with separate processing stages connected by Go channels.

## Pipeline overview

```mermaid
flowchart LR
  A[Python producer] -->|JSON messages| K[(Kafka topic: userKafka)]
  K --> B[Go consumer group]
  B -->|authCh| C[User validation]
  C -->|dataCh| D[MongoDB persistence]
  D --> E[(userDB.user)]
```

The Go application starts three concurrent stages:

1. **Consumer** — reads messages from a Kafka consumer group.
2. **Validator** — checks required user fields and email/mobile formats.
3. **Persistence** — checks for an existing email or mobile number and inserts new users into MongoDB.

The stages communicate through Go channels and use a shared context for shutdown coordination.

## Technology stack

| Component | Technology |
|---|---|
| Stream broker | Apache Kafka |
| Go client | IBM Sarama |
| Processing | Go 1.21.6, goroutines, channels, context, WaitGroup |
| Producer | Python, confluent-kafka |
| Persistence | MongoDB Go Driver |
| Configuration | YAML |
| Local broker setup | Docker Compose |

## What is implemented

- Kafka consumer-group based message consumption.
- JSON decoding into a typed `User` model.
- Required-field checks for name, age, email, city and mobile.
- Regex validation for email and mobile number formats.
- Duplicate checks for email and mobile before insert.
- MongoDB persistence to database `userDB`, collection `user`.
- Context cancellation and goroutine coordination for shutdown.
- Broker, topic and consumer-group configuration in `config.yaml`.

## Run locally

### Prerequisites

- Go **1.21.6** or compatible version
- Python with `confluent-kafka`
- Docker and Docker Compose
- MongoDB available at `localhost:27017`

### 1. Start Kafka and ZooKeeper

The repository includes a Docker Compose definition for ZooKeeper and Kafka:

```bash
docker compose up -d
```

Confirm that Kafka is reachable at `localhost:9092`, matching the checked-in `config.yaml`.

### 2. Start MongoDB

Start a MongoDB instance listening on `localhost:27017`. The Go application connects to this address and writes to `userDB.user`.

### 3. Review configuration

Edit `config.yaml` for your local Kafka broker, topic and consumer group:

```yaml
broker: localhost:9092
topic: userKafka
groupID: group1
```

### 4. Run the Go consumer pipeline

From the repository root:

```bash
go mod download
go run .
```

The app reads `config.yaml` from the current directory; set `CONFIG_PATH` to point at another file.

### 5. Run the Python producer

Install the producer dependency:

```bash
python -m pip install confluent-kafka
```

Then run:

```bash
python producer/producer.py
```

The producer reads `userData.json` from the repository root (the path is resolved relative to `producer.py`, so it works from any directory). It is configured for `localhost:9092` and the `userKafka` topic.

## Data format

The consumer expects JSON user records with these fields:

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

The mobile value must match the validation format implemented in `validate/validate.go`: `+<country-code> (<3 digits>) <3 digits>-<4 digits>`.

## Repository layout

| Path | Purpose |
|---|---|
| `main.go` | Starts the pipeline and coordinates shutdown |
| `producer/producer.py` | Sends JSON records to Kafka |
| `consumer/consumer.go` | Kafka consumer-group handler |
| `validate/validate.go` | Required-field and format validation |
| `model/model.go` | User model and MongoDB persistence |
| `config/config.go` | Loads broker, topic and group settings |
| `config.yaml` | Local Kafka configuration |
| `docker-compose.yml` | Kafka and ZooKeeper services |
| `userData.json` | Sample producer input |

## Metrics and current limitations

This repository does not currently include a reproducible throughput or latency benchmark, automated test suite, or measured failure-recovery results. No messages-per-second or processing-latency claims are made here.

A few implementation details to be aware of:

- The producer currently uses a hard-coded local file path; update it before running on another machine.
- The producer sends the sample data in a loop of **20 iterations**. This is a configured loop count, not a throughput benchmark.
- The consumer/persistence code marks a Kafka message after a successful MongoDB insert. Duplicate and validation-failure paths currently continue without marking the message in the shown implementation.
- The current pipeline is a learning/demo implementation; review retry, offset, error handling and shutdown behaviour before using it for production workloads.

## License

No license file or explicit reuse terms were confirmed during this README update. Contact the repository owner before redistributing the code.

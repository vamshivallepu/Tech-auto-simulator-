# Tech-Auto: Vehicle Telemetry Simulator & Load Testing Platform

A recreated MSc portfolio project that simulates vehicle telemetry over TCP, accepts events,
publishes them to Apache Kafka, processes events, stores them in MySQL, and provides load-test
scripts to explore throughput and reliability.

> This is a reconstructed, similar implementation—not a recovery of the original lost source files.

## Architecture

```text
Telemetry Simulator / Load Test
          |
       TCP/IP
          v
 Event Acceptance Server (Java)
          |
     Kafka topic: vehicle-telemetry
          |
          v
 Event Processing Server (Java)
          |
          v
        MySQL
```

## Stack
- Java 21
- Apache Kafka (KRaft mode, via Docker Compose)
- MySQL 8
- Maven
- Python 3 load-testing client

## Quick start

Requirements: Docker + Docker Compose, Java 21, Maven, Python 3.

1. Start Kafka and MySQL:
   ```bash
   docker compose up -d
   ```
2. Build the Java services:
   ```bash
   mvn -q -f acceptance-server/pom.xml package
   mvn -q -f processing-server/pom.xml package
   ```
3. Start the event processor in a terminal:
   ```bash
   java -jar processing-server/target/processing-server-1.0.0.jar
   ```
4. Start the TCP acceptance server in another terminal:
   ```bash
   java -jar acceptance-server/target/acceptance-server-1.0.0.jar
   ```
5. Send one test event:
   ```bash
   python load-test/send_one.py
   ```
6. Run a concurrent load test:
   ```bash
   python -m pip install -r load-test/requirements.txt
   python load-test/load_test.py --clients 20 --events 100
   ```

The TCP server listens on port `9090`. Kafka is available internally at `kafka:9092`
and from the host at `localhost:29092`. MySQL is exposed on `localhost:3306`.

## Telemetry message format

One JSON object per line:

```json
{"vehicleId":"VH-001","timestamp":"2026-01-01T10:00:00Z","speedKph":62.5,"latitude":53.4239,"longitude":-7.9407,"engineTempC":89.2}
```

## Load testing

`load-test/load_test.py` opens concurrent TCP clients, sends a configurable number of telemetry
events per client, and reports total messages, elapsed time, message rate, and failures.
It is a basic workload generator, not a production-grade benchmarking suite.

## Project layout

```text
Tech-Auto-Simulator/
├── acceptance-server/       # TCP listener, validates and publishes to Kafka
├── processing-server/       # Kafka consumer, writes accepted events to MySQL
├── load-test/               # Python event sender and concurrency test
├── mysql/init/               # Database and table initialization
├── docker-compose.yml
└── README.md
```

## Troubleshooting
- Check containers with `docker compose ps` and logs with `docker compose logs -f`.
- Ensure Java 21 and Maven are installed (`java -version`, `mvn -version`).
- If host port 9090 is busy, stop the other process or change `SERVER_PORT`.
- The services use Docker Compose service names when running in containers; the Java apps
  are designed to run locally using `localhost` endpoints by default.

## Portfolio note
Describe this as a distributed telemetry ingestion and load-testing prototype. Add your own
test results, diagrams, and measured bottlenecks after running it; do not claim benchmark
numbers before collecting them.

# Real-Time E-Commerce Data Pipeline

An end-to-end real-time data engineering project built with **Python, Apache Kafka, PySpark Structured Streaming, Delta Lake, and Docker**. The project generates simulated e-commerce order events, streams them through Kafka, validates and separates records, performs window-based analytics, and analyzes rejected orders.

## Project Overview

The pipeline demonstrates real-time data ingestion, stream processing, data validation, and analytics:

1. `source.py` generates simulated e-commerce order events.
2. Apache Kafka receives the raw events in the `orders` topic.
3. `PART-1.py` reads the raw Kafka stream and performs the initial Spark processing / Delta Lake output described in this project.
4. `PART-2.py` parses and validates incoming JSON records, then publishes valid and rejected records to separate Kafka topics.
5. `PART-3.py` reads valid records and calculates order counts and revenue by category using event-time windows.
6. `PART-4.py` reads rejected records and counts them by rejection reason using Kafka message timestamps.
7. Spark checkpoints maintain streaming progress and support recovery.

## Architecture

```text
                  source.py
                      |
                      v
                Kafka: orders
                      |
             +--------+--------+
             |                 |
             v                 v
          PART-1.py         PART-2.py
       Initial Spark      JSON Parsing &
        Processing         Validation
                               |
                       +-------+--------+
                       |                |
                       v                v
                 clean_orders     unclean_orders
                       |                |
                       v                v
                   PART-3.py         PART-4.py
                Window-Based       Rejected Order
                 Aggregation         Analysis
                       |                |
                       v                v
               Orders & Revenue    Rejection Counts
                by Category          by Reason
```

## Technologies Used

| Technology | Purpose |
|---|---|
| Python | Generate simulated order events |
| Apache Kafka | Real-time event streaming and messaging |
| PySpark | Data parsing, validation, and transformation |
| Spark Structured Streaming | Continuous stream processing and window aggregations |
| Delta Lake | Storage of processed data in Delta format where configured |
| Docker / Docker Compose | Run the Kafka and Spark environment in containers |
| PowerShell | Run Docker commands on Windows |
| Git / GitHub | Version control and project hosting |

## Project Structure

```text
real-time-ecommerce-data-pipeline/
│
├── input/
├── output/
├── checkpoints/
├── source.py
├── common.py
├── submit.sh
├── PART-1.py
├── PART-2.py
├── PART-3.py
├── PART-4.py
├── docker-compose.yml
└── README.md
```

*The folders and any additional configuration files may vary with your local project setup.*

## Kafka Topics

| Topic | Purpose |
|---|---|
| `orders` | Raw incoming e-commerce order events |
| `clean_orders` | Validated order records produced by `PART-2.py` |
| `unclean_orders` | Rejected or invalid records produced by `PART-2.py` |

Kafka is configured with three brokers. The internal bootstrap address used by Spark jobs is:

```python
BOOTSTRAP = "kafka1:19092,kafka2:19092,kafka3:19092"
```

## Processing Details

### PART-1 – Initial Kafka-to-Spark Processing

`PART-1.py` reads the raw `orders` Kafka topic using Spark Structured Streaming and applies the initial parsing and processing logic. The Delta Lake output locations and checkpoint settings are defined in the project code/configuration.

### PART-2 – Real-Time Data Validation and Kafka Output

`PART-2.py` reads raw order events from `orders`, parses JSON using a predefined schema, and validates the records.

Validation checks include:

- `order_id` and `user_id` must not be null.
- `quantity` must be greater than zero.
- `unit_price` must be greater than zero.
- `event_time` must be valid.
- Malformed JSON records are rejected.

Valid records are published to `clean_orders`; rejected records are published to `unclean_orders` with a rejection reason and source information.

### PART-3 – Window-Based Order Aggregation

`PART-3.py` reads validated records from `clean_orders` and performs real-time aggregation:

- Parses the JSON messages and converts `event_time` to a timestamp.
- Uses a **1-minute tumbling window** and a **2-minute watermark**.
- Groups records by category and time window.
- Calculates total order count and total revenue (`quantity * unit_price`).
- Displays updates in the console every 15 seconds.

Output columns: `window_start`, `window_end`, `category`, `total_orders`, `total_revenue`.

Checkpoint: `/opt/jobs/checkpoints/03_window_aggregation`.

### PART-4 – Rejected Order Analysis

`PART-4.py` reads rejected records from `unclean_orders` and monitors data quality:

- Parses the rejected-record JSON.
- Uses the Kafka message timestamp because the original `event_time` may be invalid.
- Uses a **1-minute tumbling window** and a **1-minute watermark**.
- Groups records by rejection reason and counts rejected records.
- Displays updates in the console every 15 seconds.

Rejection reasons include `malformed_json`, `missing_order_id`, `missing_user_id`, `invalid_quantity`, `invalid_unit_price`, and `invalid_event_time`.

Output columns: `win_start`, `win_end`, `reject_reason`, `rejected`.

Checkpoint: `/opt/jobs/checkpoints/04_rejects`.

## How to Run the Project from GitHub (Windows / PowerShell)

Follow these steps in order. Run the commands from the project root directory, where `docker-compose.yml` is located.

### 1. Prerequisites

Install and start:

- [Docker Desktop](https://www.docker.com/products/docker-desktop/)
- [Git](https://git-scm.com/downloads)
- Windows PowerShell

Make sure Docker Desktop is running before executing Docker commands.

### 2. Clone the GitHub Repository

Open PowerShell and run:

```powershell
git clone <YOUR-GITHUB-REPOSITORY-URL>
cd <YOUR-REPOSITORY-FOLDER>
```

Replace the placeholders with your actual GitHub repository URL and folder name.

### 3. Start Kafka and Spark Containers

From the project root, run:

```powershell
docker compose up -d
```

Check that the containers are running:

```powershell
docker ps
```

Wait until the Kafka brokers and Spark services are ready before starting the jobs.

Create the Kafka topics (first run only):

```powershell
foreach ($topic in "orders", "clean_orders", "unclean_orders") {
  docker exec kafka1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka1:19092 --create --if-not-exists --topic $topic --partitions 3 --replication-factor 3
}
```

Install the Python Kafka client used by the producer:

```powershell
docker exec spark-master python3 -m pip install kafka-python
```

### 4. Run PART-1.py

Open **PowerShell Terminal 1** and run:

```powershell
docker exec -it spark-master bash /opt/jobs/submit.sh PART-1.py
```

Keep this terminal open while the streaming application runs.

### 5. Run PART-2.py

Open **PowerShell Terminal 2** and run:

```powershell
docker exec -it spark-master bash /opt/jobs/submit.sh PART-2.py
```

This job reads from `orders` and publishes validated records to `clean_orders` and rejected records to `unclean_orders`. Keep this terminal open.

### 6. Run PART-3.py

Open **PowerShell Terminal 3** and run:

```powershell
docker exec -it spark-master bash /opt/jobs/submit.sh PART-3.py
```

This job reads `clean_orders` and prints the category-wise window aggregation. Keep this terminal open.

### 7. Run PART-4.py

Open **PowerShell Terminal 4** and run:

```powershell
docker exec -it spark-master bash /opt/jobs/submit.sh PART-4.py
```

This job reads `unclean_orders` and prints rejected-order counts by rejection reason. Keep this terminal open.

### 8. Start the Kafka Consumer (Optional – View Raw Orders)

Open **PowerShell Terminal 5** and run:

```powershell
docker exec -it kafka1 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka1:19092 --topic orders --from-beginning
```

This displays messages from the raw `orders` topic. Press `Ctrl+C` to stop the consumer. You can also inspect `clean_orders` or `unclean_orders` by changing the topic name in the command.

### 9. Start the Python Data Producer

After the streaming jobs are running, open **PowerShell Terminal 6** and run:

```powershell
docker exec -it spark-master python3 /opt/jobs/source.py --rate 2
```

This generates approximately two order events per second and publishes them to Kafka. The Spark streaming jobs should now begin processing the incoming events. Keep the producer running; press `Ctrl+C` when you want to stop generating events.

## Execution Order – Quick Reference

Start the services first, then run each streaming job in its own terminal, and start the producer last:

| Order | PowerShell terminal | Command / action |
|---:|---|---|
| 1 | Any | `docker compose up -d` |
| 2 | Terminal 1 | `docker exec -it spark-master bash /opt/jobs/submit.sh PART-1.py` |
| 3 | Terminal 2 | `docker exec -it spark-master bash /opt/jobs/submit.sh PART-2.py` |
| 4 | Terminal 3 | `docker exec -it spark-master bash /opt/jobs/submit.sh PART-3.py` |
| 5 | Terminal 4 | `docker exec -it spark-master bash /opt/jobs/submit.sh PART-4.py` |
| 6 | Terminal 5 (optional) | Kafka console consumer command shown above |
| 7 | Terminal 6 | `docker exec -it spark-master python3 /opt/jobs/source.py --rate 2` |

**Important:** Each Spark streaming job runs continuously in the foreground, so do not run all jobs one after another in the same terminal. Open a separate PowerShell terminal for each job and leave it running. Start the producer after the consumers/streaming jobs so they are ready to receive new events.

## Viewing Results and Monitoring

- **Kafka consumer:** Use the console-consumer command above to inspect raw messages in `orders`.
- **Kafka UI:** Open `http://localhost:8080` if Kafka UI is enabled in your Docker Compose configuration.
- **Spark Master UI:** Open `http://localhost:8081` if the Spark master UI is mapped to this port.
- **Spark application UI:** Check the application URL printed in the Spark logs; the port may change if the default port is already in use.

To stop an individual job, press `Ctrl+C` in that job's terminal. To stop the Docker environment, run from the project root:

```powershell
docker compose down
```

## Spark and Delta Dependencies

The project setup uses:

- Apache Spark 3.5.1
- Scala 2.12
- Delta Lake 3.2.0
- Spark Kafka Connector 3.5.1

The dependencies are configured in `submit.sh`:

```bash
--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,io.delta:delta-spark_2.12:3.2.0
```

Delta Lake extensions and the Spark session configuration are defined in `common.py`.

## Key Concepts Demonstrated

- Real-time data ingestion with Kafka producers and topics
- Kafka brokers, partitions, and replication
- Spark Structured Streaming
- JSON parsing and schema validation
- Valid and rejected record routing
- Event-time window aggregation
- Tumbling windows and watermarks
- Real-time revenue and order-count analytics
- Data quality monitoring
- Delta Lake and Parquet storage where configured
- Streaming checkpoints and fault tolerance
- Docker-based distributed processing

## Project Status

Implemented components include the Docker-based Kafka and Spark environment, Python order-event producer, Kafka-to-Spark integration, JSON parsing and validation, clean/unclean Kafka topics, window-based revenue aggregation, rejected-order analysis, and streaming checkpoint configurations.

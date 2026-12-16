# Real-Time E-Commerce Data Pipeline

A real-time data engineering project built using **Apache Kafka, PySpark Structured Streaming, Delta Lake, and Docker**. The pipeline generates simulated e-commerce order events, streams them through Kafka, processes them using Spark, separates valid and corrupt records, and stores the output in Delta Lake format.

## Project Overview

This project demonstrates a real-time streaming ETL pipeline for processing e-commerce order data.

The pipeline performs the following operations:

1. Generates simulated e-commerce order events using Python.
2. Publishes order events to an Apache Kafka topic.
3. Reads streaming data from Kafka using PySpark Structured Streaming.
4. Parses incoming JSON messages using a defined schema.
5. Separates valid and corrupt records.
6. Stores valid and corrupt records separately in Delta Lake.
7. Uses checkpointing to maintain streaming progress.

## Architecture

```text
Python Data Producer
        |
        v
   Apache Kafka
   Topic: orders
        |
        v
PySpark Structured Streaming
        |
        v
    JSON Parsing
        |
        v
 Data Validation
        |
        +-------------------+
        |                   |
        v                   v
   Valid Records       Corrupt Records
        |                   |
        v                   v
    Delta Lake           Delta Lake
   /output/valid       /output/corrupt
        |                   |
        v                   v
  Checkpointing        Checkpointing
```

## Technologies Used

| Technology | Purpose |
|---|---|
| Python | Generate simulated order data |
| Apache Kafka | Real-time event streaming |
| PySpark | Stream processing and transformation |
| Spark Structured Streaming | Process continuous data streams |
| Delta Lake | Store processed data in Delta format |
| Docker | Containerized development environment |
| PowerShell | Execute Docker commands |

## Project Structure

```text
real-time-ecommerce-data-pipeline/
│
├── input/
│   ├── ORDERS/
│   └── S3/
│
├── output/
│   ├── valid/
│   └── corrupt/
│
├── checkpoints/
│   ├── valid/
│   └── corrupt/
│
├── source.py
├── common.py
├── submit.sh
├── PART-1.py
│
└── README.md
```

## Data Source

The project uses a Python producer (`source.py`) to generate simulated e-commerce order events.

Example JSON event:

```json
{
  "order_id": "ORD101",
  "user_id": "U101",
  "category": "Electronics",
  "product": "Laptop",
  "quantity": 1,
  "unit_price": 50000,
  "country": "India",
  "event_time": "2026-12-14T10:30:00"
}
```

The producer sends these events to the Kafka topic:

```text
orders
```

The producer supports configurable event generation rates and can generate invalid JSON and other test records.

## Kafka Configuration

Kafka is configured with three brokers:

```python
BOOTSTRAP = "kafka1:19092,kafka2:19092,kafka3:19092"
```

The Kafka topic is:

```text
orders
```

Topic configuration:

- Partitions: 3
- Replication Factor: 3

## Spark Streaming Processing

The Spark application (`PART-1.py`) reads data from Kafka using:

```python
spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", BOOTSTRAP) \
    .option("subscribe", "orders") \
    .option("maxOffsetsPerTrigger", 20) \
    .option("startingOffsets", "earliest") \
    .load()
```

Incoming Kafka messages are converted from JSON strings into structured Spark columns using `from_json()`.

### Data Validation

The pipeline currently separates records into two streams:

**Valid Records**
- Records with a non-null `user_id`.
- Records without a detected JSON parsing error.

**Corrupt Records**
- Records with a null `user_id`.
- Records containing invalid JSON detected by the parsing logic.

Negative `unit_price` values are not automatically treated as corrupt records.

## Delta Lake Storage

The processed data is stored in separate Delta Lake destinations.

| Dataset | Storage Location |
|---|---|
| Valid records | `/opt/jobs/output/valid` |
| Corrupt records | `/opt/jobs/output/corrupt` |

Each streaming query has its own checkpoint location.

```text
/opt/jobs/checkpoints/valid
/opt/jobs/checkpoints/corrupt
```

Delta Lake maintains transaction logs in `_delta_log` and stores data files in Parquet format.

## Running the Project

### 1. Start the Spark Streaming Application

Open the first PowerShell terminal:

```powershell
docker exec -it spark-master bash /opt/jobs/submit.sh PART-1.py
```

### 2. Start the Kafka Producer

Open a second PowerShell terminal:

```powershell
docker exec -it spark-master python3 /opt/jobs/source.py --rate 2
```

This generates approximately two order events per second.

### 3. Check the Output Files

To see generated Parquet files:

```powershell
docker exec spark-master find /opt/jobs/output -name "*.parquet"
```

To inspect the output directory:

```powershell
docker exec spark-master ls -R /opt/jobs/output
```

## Spark and Delta Dependencies

The project uses:

- Apache Spark 3.5.1
- Scala 2.12
- Delta Lake 3.2.0
- Spark Kafka Connector 3.5.1

Dependencies are configured through `submit.sh`:

```bash
--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,io.delta:delta-spark_2.12:3.2.0
```

Delta Lake extensions are configured in `common.py`.

## Key Concepts Demonstrated

- Real-time data ingestion
- Kafka producers and topics
- Kafka partitions and replication
- Spark Structured Streaming
- JSON parsing and schema definition
- Data validation and corrupt record handling
- Delta Lake storage
- Parquet files
- Streaming checkpoints
- Docker-based distributed processing

## Project Status

**Implemented so far:**
- Docker-based Kafka and Spark environment.
- Three Kafka brokers and the `orders` topic.
- Python-based e-commerce data producer.
- Kafka-to-Spark Structured Streaming integration.
- JSON parsing and valid/corrupt record separation.
- Delta Lake output and separate checkpoint configurations.

**Next
## Part 2: Real-Time Data Validation and Kafka Output

In this stage, I implemented real-time data processing using **Apache Spark Structured Streaming** and **Apache Kafka**.

### Workflow

1. Read incoming order events from the Kafka `orders` topic.
2. Parse JSON messages using a predefined PySpark schema.
3. Validate incoming records based on required fields and data conditions.
4. Separate records into two DataFrames:
   - **Clean Records:** Valid order records.
   - **Unclean Records:** Invalid, incomplete, or malformed order records.
5. Publish the processed records into separate Kafka topics.

### Kafka Topics

| Topic | Description |
|---|---|
| `orders` | Raw incoming order events |
| `clean_orders` | Validated order records |
| `unclean_orders` | Rejected or invalid records |

### Data Validation

The pipeline checks:
- `order_id` and `user_id` must not be null.
- `quantity` must be greater than zero.
- `unit_price` must be greater than zero.
- `event_time` must not be null.
- Malformed JSON records are routed to the unclean topic.

### Running Kafka Consumers

To view clean records:

```bash
docker exec -it kafka1 /opt/kafka/bin/kafka-console-consumer.sh \
--bootstrap-server kafka1:19092 \
--topic clean_orders \
--from-beginning
```

To view rejected records:

```bash
docker exec -it kafka1 /opt/kafka/bin/kafka-console-consumer.sh \
--bootstrap-server kafka1:19092 \
--topic unclean_orders \
--from-beginning
```

### Technologies Used

- Apache Kafka – Real-time message streaming
- PySpark Structured Streaming – Real-time data processing
- Python – Data parsing and validation
- Docker – Containerized environment

### Result

Successfully implemented a real-time validation pipeline that consumes raw e-commerce order events, separates valid and invalid records, and publishes them to dedicated Kafka topics for downstream processing.

## PART 3 & 4: Real-Time Analytics Using Spark Structured Streaming

### PART 3 – Window-Based Order Aggregation

In this stage, we consume validated records from the Kafka `clean_orders` topic and perform real-time aggregation using Spark Structured Streaming.

**Implementation:**
- Read clean order data from Kafka.
- Parse JSON messages into a structured DataFrame.
- Convert `event_time` into a timestamp.
- Apply a **1-minute tumbling window**.
- Apply a **2-minute watermark** to handle late-arriving events.
- Group records by `category` and time window.
- Calculate:
  - `total_orders`: Count of orders per category.
  - `total_revenue`: Sum of order amounts.
- Display updated aggregation results in the console every 15 seconds.

**Output columns:**
- `window_start`
- `window_end`
- `category`
- `total_orders`
- `total_revenue`

**Configuration:**
- Window duration: 1 minute
- Watermark: 2 minutes
- Output mode: Update
- Trigger interval: 15 seconds
- Checkpoint: `/opt/jobs/checkpoints/03_window_aggregation`

### PART 4 – Rejected Order Analysis

In this stage, we consume rejected records from the Kafka `unclean_orders` topic and analyze data-quality issues using Spark Structured Streaming.

**Implementation:**
- Read rejected order messages from Kafka.
- Parse JSON records using a predefined schema.
- Use Kafka's message timestamp because rejected records may contain invalid event timestamps.
- Apply a **1-minute tumbling window**.
- Apply a **1-minute watermark**.
- Group rejected records by `reject_reason` and time window.
- Calculate the total number of rejected records for each reason.
- Display updated results in the console every 15 seconds.

**Rejection reasons include:**
- `malformed_json`
- `missing_user_id`
- `invalid_quantity`
- `invalid_unit_price`
- `invalid_event_time`

**Output columns:**
- `win_start`
- `win_end`
- `reject_reason`
- `rejected`

**Configuration:**
- Window duration: 1 minute
- Watermark: 1 minute
- Output mode: Update
- Trigger interval: 15 seconds
- Checkpoint: `/opt/jobs/checkpoints/04_rejects`

### Overall Streaming Architecture

```text
             Producer.py
                  |
                  v
            Kafka: orders
                  |
                  v
              PART-2.py
          Data Parsing & Validation
                  |
          +-------+--------+
          |                |
          v                v
     clean_orders     unclean_orders
          |                |
          v                v
       PART-3.py         PART-4.py
          |                |
          v                v
    Window-Based       Rejected Order
    Aggregation          Analysis
          |                |
          v                v
   Orders & Revenue    Rejection Counts
      by Category       by Reason
```

### Key Concepts Implemented

- Kafka integration with Spark Structured Streaming
- JSON parsing and data validation
- Real-time data quality monitoring
- Event-time window aggregation
- Tumbling windows and watermarks
- Checkpointing for fault tolerance
- Update output mode and processing-time triggers

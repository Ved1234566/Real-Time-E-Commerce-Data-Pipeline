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

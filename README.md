
# Real-Time Streaming Pipeline | Kafka & Azure Databricks

## Project Overview

An end-to-end real-time data engineering pipeline that ingests food order events using Confluent Kafka, processes streaming data using PySpark in Azure Databricks, and stores structured records in Delta Lake.

This project demonstrates event-driven architecture, streaming ingestion, micro-batch processing, JSON deserialization, checkpointing and Unity Catalog integration.

## Architecture

```mermaid
flowchart TD
    A["Python Producer - VS Code"] --> B["Confluent Kafka - topic_2"]
    B --> C["Azure Databricks"]
    C --> D["PySpark Structured Streaming"]
    D --> E["JSON Parsing and Transformation"]
    E --> F["Bronze Delta Table"]
    D -.-> G["Checkpoint Volume"]
```

## Tech Stack

| Technology | Purpose |
|---|---|
| Python | Event generation and production |
| Confluent Kafka | Real-time message streaming |
| Azure Databricks | Stream processing |
| PySpark | Data transformation |
| Delta Lake | Persistent data storage |
| Unity Catalog | Centralized data governance |
| UV | Python dependency management |
| Git & GitHub | Version control |

## Pipeline Workflow

1. Generate food order events using Python.
2. Serialize order events into JSON messages.
3. Publish messages to the Kafka topic `topic_2`.
4. Distribute messages across partitions using city as the key.
5. Consume messages using PySpark Structured Streaming.
6. Deserialize JSON messages using an explicit schema.
7. Extract order details and Kafka metadata.
8. Process incoming records through micro-batches.
9. Append structured records into a Bronze Delta table.
10. Maintain streaming progress using checkpointing.

## Key Features

- Real-time event-driven data ingestion
- Key-based Kafka partitioning
- Secure SASL_SSL authentication
- JSON serialization and deserialization
- Explicit schema definition
- Micro-batch stream processing
- Checkpoint-based fault recovery
- Incremental Delta Lake ingestion
- Kafka partition and offset tracking
- Unity Catalog integration

## Data Schema

| Column | Data Type |
|---|---|
| order_id | Integer |
| user_id | Integer |
| item | String |
| city | String |
| topic | String |
| partition | Integer |
| offset | Long |
| timestamp | Timestamp |

## Streaming Configuration

| Parameter | Value |
|---|---|
| Kafka Topic | topic_2 |
| Starting Offsets | earliest |
| Maximum Offsets Per Trigger | 10 |
| Processing Trigger | 10 seconds |
| Output Mode | append |
| Storage Format | Delta |
| Authentication | SASL_SSL / PLAIN |
| Producer Acknowledgement | all |

## Unity Catalog Structure

```
ct_ws/
└── bronze/
    ├── kafka_orders (Delta Table)
    └── checkpoints (Volume)
        ├── kafka_preview/
        └── kafka_orders/
```

## Project Structure

```
kafka-project/
├── notebooks/
│   └── kafka_consumer.ipynb
├── screenshots/
│   ├── 01_producer_execution.png
│   ├── 02_kafka_messages.png
│   ├── 03_kafka_topic.png
│   └── 04_delta_table_history.png
├── src/
│   └── kafka_project/
├── producer.py
├── .env.example
├── .gitignore
├── .python-version
├── pyproject.toml
├── uv.lock
└── README.md
```

## Project Implementation

### 1. Python Producer Execution

Order events are published to Confluent Kafka using a Python producer.

![Producer Execution](screenshots/01_producer_execution.png)

### 2. Confluent Kafka Topic

A dedicated Kafka topic is used to receive and distribute incoming order events.

![Kafka Topic](screenshots/03_kafka_topic.png)

### 3. Kafka Messages

JSON messages are stored in Kafka along with their keys, partitions and offsets.

![Kafka Messages](screenshots/02_kafka_messages.png)

### 4. Delta Lake Transaction History

Delta Lake maintains transaction history for monitoring incremental streaming writes.

![Delta Table History](screenshots/04_delta_table_history.png)

## Getting Started

### Prerequisites

- Python
- UV package manager
- Confluent Cloud Kafka cluster
- Azure Databricks workspace
- Unity Catalog-enabled compute

### 1. Clone the Repository

```bash
git clone https://github.com/chaitanya44-bit/kafka-azure-databricks-streaming-pipeline.git
cd kafka-azure-databricks-streaming-pipeline
```

### 2. Install Dependencies

```bash
uv sync
```

### 3. Configure Environment Variables

Create a `.env` file using `.env.example` and configure your Kafka credentials.

```env
BOOTSTRAP_SERVERS=your-bootstrap-server:9092
API_KEY=your-api-key
API_SECRET=your-api-secret
TOPIC_NAME=topic_2
```

### 4. Run the Kafka Producer

```bash
uv run python producer.py
```

### 5. Configure Azure Databricks

- Create a compatible Databricks compute cluster.
- Import `notebooks/kafka_consumer.ipynb`.
- Configure Kafka credentials securely.
- Update the catalog name if required.
- Create the Bronze schema and checkpoint volume.
- Execute the streaming consumer notebook.

### 6. Query the Delta Table

```sql
SELECT * FROM ct_ws.bronze.kafka_orders;
```

### 7. Stop the Streaming Query

```python
query.stop()
```

Terminate the compute cluster when no longer required.

## Security

Kafka credentials are managed through environment variables on the producer side. Databricks Secret Scopes are recommended for secure credential management on the consumer side.

Sensitive credentials and local environment files must not be committed to GitHub.

## Future Enhancements

- Silver and Gold Medallion Architecture layers
- Streaming data quality validation
- Duplicate event handling
- Real-time business aggregations
- Power BI dashboard integration
- Confluent Schema Registry integration
- Automated pipeline monitoring

## Author

**Chaitanya Tupe**

Data Engineering | Azure | Databricks | Microsoft Fabric | PySpark | SQL

[LinkedIn](https://www.linkedin.com/in/chaitanya-tupe) | [GitHub](https://github.com/chaitanya44-bit)

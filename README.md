# Kafka Appointment Processing Application

This application consumes appointment events from a Kafka topic, processes them to maintain a workload map for doctors, and sends summaries of doctor workloads and cancellation statistics to another Kafka topic.

## Prerequisites

*   Docker
*   Docker Compose (optional)
*   Kafka cluster

## Installation

1.  Clone the repository.
2.  Create a `requirements.txt` file (see example above)
3.  Create a `.env` file (see example above)

## Configuration

The application is configured using environment variables.  Create a `.env` file in the same directory as the `docker-compose.yml` (if using) or set the environment variables directly.

*   `BOOTSTRAP_SERVERS`: Kafka bootstrap servers (default: `localhost:9092`).
*   `SASL_USERNAME`: SASL username for Kafka authentication.
*   `SASL_PASSWORD`: SASL password for Kafka authentication.
*   `INPUT_TOPIC`: Kafka topic to consume appointment events from (default: `appointment_events`).
*   `OUTPUT_TOPIC`: Kafka topic to send doctor summaries to (default: `doctor_summary`).
*   `GROUP_ID`: Kafka consumer group ID (default: `appointment_consumer_group`).
*   `SECURITY_PROTOCOL`: Security protocol for Kafka connection (default: `SASL_PLAINTEXT`).
*   `SASL_MECHANISM`: SASL mechanism for Kafka authentication (default: `SCRAM-SHA-512`).
*   `RETRY_COUNT`: Number of times to retry Kafka connection (default: `3`).
*   `RETRY_BACKOFF_SEC`: Seconds to wait between Kafka connection retries (default: `5`).
*   `DLQ_TOPIC`: Kafka topic to send dead-letter messages to (default: `appointment_events_dlq`).

## Usage

### Using Docker Compose

1.  Create a `docker-compose.yml` file (example below).
2.  Run `docker-compose up --build` to build and start the application.

```yaml
version: "3.8"
services:
  app:
    build: .
    env_file:
      - .env
    depends_on:
      - kafka

  kafka:
    image: confluentinc/cp-kafka:latest # Replace with your Kafka setup
    environment:
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092
      KAFKA_LISTENERS: PLAINTEXT://0.0.0.0:9092
```

### Using Docker

1.  Build the Docker image:

```bash
docker build -t appointment-processor .
```

2.  Run the Docker container, setting the environment variables:

```bash
docker run -e BOOTSTRAP_SERVERS=localhost:9092 -e SASL_USERNAME=your_username -e SASL_PASSWORD=your_password -e INPUT_TOPIC=appointment_events -e OUTPUT_TOPIC=doctor_summary  appointment-processor
```

## Important Considerations

*   **Error Handling:** The application includes basic error handling and retry logic for Kafka connections and message processing.  More robust error handling, logging, and monitoring should be implemented for production deployments.
*   **Scalability:**  For high-volume event processing, consider deploying multiple instances of the application with a shared consumer group ID to scale consumption.
*   **Idempotency:**  The provided code is not idempotent.  If a message is processed more than once (e.g., due to a consumer rebalance), the workload map may be inaccurate.  Implement idempotent processing if necessary.
*   **Assumptions:** The code assumes appointments are 1 hour long and uses this in workload calculations.  This can be configured via environment variables, but the code would need modified to account for dynamic appointment lengths.
*   **Timezones**: The code converts the time to UTC by replacing the "Z". Be sure that this conversion is appropriate for your data.
*   **Dependencies**: Ensure kafka is running and accessible. Also, ensure the topics are created.

## Disclaimer

This code is provided as an example and may require modification to meet the specific requirements of your environment.

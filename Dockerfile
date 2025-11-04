FROM python:3.9-slim-buster

WORKDIR /app

# Install dependencies
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy application code
COPY app.py .

# Set environment variables (example - override in docker-compose or when running)
ENV BOOTSTRAP_SERVERS=localhost:9092
ENV SASL_USERNAME=""
ENV SASL_PASSWORD=""
ENV INPUT_TOPIC=appointment_events
ENV OUTPUT_TOPIC=doctor_summary
ENV GROUP_ID=appointment_consumer_group
ENV SECURITY_PROTOCOL=SASL_PLAINTEXT
ENV SASL_MECHANISM=SCRAM-SHA-512
ENV RETRY_COUNT=3
ENV RETRY_BACKOFF_SEC=5
ENV DLQ_TOPIC=appointment_events_dlq

# Command to run the application
CMD ["python", "app.py"]
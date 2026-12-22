FROM python:3.9-slim

WORKDIR /app

# Install required packages
RUN pip install --no-cache-dir kafka-python==2.0.2

# Copy the producer script
COPY producer.py /app/

# Run the producer
CMD ["python", "-u", "producer.py"]

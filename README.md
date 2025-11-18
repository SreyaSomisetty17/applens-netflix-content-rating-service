# Content Rating Service

Microservice for content age ratings (pg, r, etc.) in the Netflix platform.

## Features
- Content age ratings (PG, R, etc.)

## Endpoints
- `GET /` - Health check
- `GET /health` - Detailed health status

## Environment Variables
- `KAFKA_BOOTSTRAP_SERVERS` - Kafka broker address (default: localhost:9092)

## Running
```bash
pip install -r requirements.txt
python app.py
```

Service runs on port 9029

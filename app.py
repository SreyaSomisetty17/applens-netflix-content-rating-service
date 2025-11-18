"""
Content age ratings (PG, R, etc.)
"""
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from typing import Optional, List
import httpx
import json
from kafka import KafkaProducer
import os
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = FastAPI(title="Content Rating Service", version="1.0.0")

# Kafka setup
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)



# Service URLs
CONTENT_CATALOG_SERVICE_URL = os.getenv("CONTENT_CATALOG_SERVICE_URL", "http://localhost:9005")
PARENTAL_CONTROL_SERVICE_URL = os.getenv("PARENTAL_CONTROL_SERVICE_URL", "http://localhost:9030")

# In-memory data store (for demo purposes)
data_db = {}


@app.get("/")
def health_check():
    return {"service": "applens-netflix-content-rating-service", "status": "healthy", "port": 9029}


@app.get("/health")
def detailed_health():
    return {
        "service": "applens-netflix-content-rating-service",
        "status": "healthy",
        "port": 9029,
        "version": "1.0.0"
    }



@app.post("/events/sample")
def send_sample_event():
    """Send a sample event to Kafka"""
    event_type = "content_rating.assigned"
    producer.send("content-rating-events", {
        "event_type": event_type,
        "service": "applens-netflix-content-rating-service",
        "timestamp": "2025-01-12T10:00:00Z"
    })
    logger.info(f"Published {event_type} to content-rating-events")
    return {"status": "sent", "event_type": event_type, "topic": "content-rating-events"}



@app.get("/api/content/{content_id}")
def call_content(content_id: str = "default"):
    """Call applens-netflix-content-catalog-service service"""
    try:
        with httpx.Client() as client:
            response = client.get(f"{CONTENT_CATALOG_SERVICE_URL}/content/{content_id}")
            response.raise_for_status()
            return response.json()
    except httpx.RequestError as e:
        logger.error(f"Error calling applens-netflix-content-catalog-service: {e}")
        raise HTTPException(status_code=503, detail="applens-netflix-content-catalog-service unavailable")


@app.get("/api/check")
def call_check():
    """Call applens-netflix-parental-control-service service"""
    try:
        with httpx.Client() as client:
            response = client.get(f"{PARENTAL_CONTROL_SERVICE_URL}/controls/check")
            response.raise_for_status()
            return response.json()
    except httpx.RequestError as e:
        logger.error(f"Error calling applens-netflix-parental-control-service: {e}")
        raise HTTPException(status_code=503, detail="applens-netflix-parental-control-service unavailable")


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=9029)

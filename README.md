# EventFlow — Live Pub/Sub Pipeline Web App

A teaching simulation of a Kafka-style pub/sub system connecting a polished dashboard with a real Python pub/sub backend.

## File Structure

- `message.py`   : Message dataclass definition
- `storage.py`   : SQLite durable store (thread-safe, locked)
- `broker.py`    : Broker core logic (topic creation, partition routing, load-balancing, polling)
- `producer.py`  : Producer publishing core logic
- `consumer.py`  : Consumer polling logic running in background threads
- `api.py`       : FastAPI bridge exposing APIs and serving the dashboard
- `dashboard.html`: The frontend user interface served at `/`
- `requirements.txt`: Python package dependencies

## Running the Application

### 1. Install Dependencies
Make sure you have Python 3 installed. Install the required packages:
```bash
pip install -r requirements.txt
```

### 2. Start the FastAPI Server
Run Uvicorn to host the API and dashboard:
```bash
uvicorn api:app --port 8000
```

### 3. Open the Dashboard
Open your browser and navigate to:
```
http://localhost:8000/
```
From here you can publish events, create topics, watch live partition logs and consumer states, and observe throughput metrics.

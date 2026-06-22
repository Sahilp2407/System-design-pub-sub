import os
import time
import json
import logging
import threading
import datetime
from collections import deque
from typing import Optional, Any
from contextlib import asynccontextmanager
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse, FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

from broker import Broker
from producer import Producer
from consumer import Consumer

DB = "eventflow.db"

# Globals
broker = None
producer = None
analytics_consumers = []
notification_consumers = []
current_topic = "user-events"

# Thread-safe collections
events_buffer = deque(maxlen=200)
events_lock = threading.Lock()

publish_times = []
publish_times_lock = threading.Lock()

# Logging setup
logging.basicConfig(level=logging.INFO)
log = logging.getLogger("API")

def record_event(event_type: str, text: str):
    ts = datetime.datetime.now().strftime("%H:%M:%S")
    with events_lock:
        events_buffer.append({
            "ts": ts,
            "type": event_type,
            "text": text
        })

def record_publish():
    with publish_times_lock:
        publish_times.append(time.time())

def get_throughput():
    now = time.time()
    with publish_times_lock:
        while publish_times and publish_times[0] < now - 1.0:
            publish_times.pop(0)
        return len(publish_times)

def event_sink(event_type: str, group: str, consumer_id: str, partition: int, offset: int, key: Optional[str], value_str: str):
    if event_type == "recv":
        text = f"RECV     {group}/{consumer_id} part={partition} offset={offset} key={key or 'None'}"
        record_event("recv", text)
    elif event_type == "fail":
        text = f"FAIL     {group}/{consumer_id} part={partition} offset={offset} → retry"
        record_event("fail", text)

def get_partition_message_count(topic: str, partition: int) -> int:
    if broker is None or broker.storage is None:
        return 0
    with broker.storage._lock:
        row = broker.storage._conn.execute(
            "SELECT COUNT(*) AS c FROM messages WHERE topic=? AND partition=?",
            (topic, partition)
        ).fetchone()
        return row["c"] if row else 0

@asynccontextmanager
async def lifespan(app: FastAPI):
    global broker, producer, analytics_consumers, notification_consumers
    
    # Fresh start
    if os.path.exists(DB):
        try:
            os.remove(DB)
        except Exception as e:
            log.warning(f"Could not remove database on startup: {e}")
            
    broker = Broker(DB)
    broker.create_topic("user-events", num_partitions=3)
    broker.create_topic("orders", num_partitions=2)
    
    producer = Producer(broker, "api-producer")
    
    # Consumers
    a1 = Consumer(broker, "user-events", "analytics", "A1", fail_rate=0.0, poll_interval=0.7, event_sink=event_sink)
    a2 = Consumer(broker, "user-events", "analytics", "A2", fail_rate=0.0, poll_interval=0.7, event_sink=event_sink)
    n1 = Consumer(broker, "user-events", "notifications", "N1", fail_rate=0.18, poll_interval=0.7, event_sink=event_sink)
    
    # Let consumers also join orders topic group
    broker.join_group("orders", "analytics", "A1")
    broker.join_group("orders", "analytics", "A2")
    broker.join_group("orders", "notifications", "N1")
    
    analytics_consumers.extend([a1, a2])
    notification_consumers.append(n1)
    
    # Start consumer threads
    for c in (a1, a2, n1):
        c.start()
        
    record_event("system", "READY    EventFlow broker online — topic 'user-events' (3 partitions)")
    record_event("system", "GROUPS   analytics [A1,A2] · notifications [N1]")
    
    yield
    
    # Stop consumer threads
    for c in (a1, a2, n1):
        c.stop()
    if broker and broker.storage:
        broker.storage.close()

app = FastAPI(lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Mount current directory as static files (safe fallback)
app.mount("/static", StaticFiles(directory="."), name="static")

# Request Schemas
class PublishRequest(BaseModel):
    topic: str
    key: Optional[str] = None
    action: str

class TopicCreate(BaseModel):
    name: str
    partitions: int

class TopicSelect(BaseModel):
    topic: str

@app.get("/")
def read_root():
    return FileResponse("index.html")

@app.get("/sw.js")
def read_sw():
    return FileResponse("sw.js", media_type="application/javascript")

@app.get("/dashboard")
def read_dashboard():
    return FileResponse("dashboard.html")

@app.get("/architecture")
def read_architecture():
    return FileResponse("architecture.html")

@app.get("/api/state")
def get_state():
    if broker is None or broker.storage is None:
        return {}
        
    # 1. Fetch topics list from SQLite
    with broker.storage._lock:
        rows = broker.storage._conn.execute("SELECT name, num_partitions FROM topics").fetchall()
    topics_list = [{"name": r["name"], "partitions": r["num_partitions"]} for r in rows]
    
    # 2. Fetch lanes (messages grouped by partition) for current topic
    lanes = []
    num_parts = broker.storage.get_num_partitions(current_topic) or 0
    for p in range(num_parts):
        with broker.storage._lock:
            msg_rows = broker.storage._conn.execute(
                "SELECT offset, key, value FROM messages WHERE topic=? AND partition=? ORDER BY offset ASC",
                (current_topic, p)
            ).fetchall()
        messages_list = []
        for mr in msg_rows:
            try:
                val = json.loads(mr["value"])
            except:
                val = {}
            messages_list.append({
                "offset": mr["offset"],
                "key": mr["key"],
                "action": val.get("action", "")
            })
        lanes.append({
            "partition": p,
            "messages": messages_list
        })
        
    # 3. Calculate consumer groups details (A1, A2 for analytics, N1 for notifications)
    # Analytics Group
    analytics_consumers_list = []
    for cid in ["A1", "A2"]:
        consumer_obj = next((c for c in analytics_consumers if c.consumer_id == cid), None)
        processed = consumer_obj.processed if consumer_obj else 0
        assigned = broker.get_assignment(current_topic, "analytics", cid)
        lag = 0
        for p in assigned:
            avail = get_partition_message_count(current_topic, p)
            committed = broker.storage.get_committed_offset(current_topic, "analytics", p)
            lag += max(0, avail - committed - 1)
        analytics_consumers_list.append({
            "id": cid,
            "partitions": assigned,
            "processed": processed,
            "lag": lag
        })
        
    # Notifications Group
    notifications_consumers_list = []
    for cid in ["N1"]:
        consumer_obj = next((c for c in notification_consumers if c.consumer_id == cid), None)
        processed = consumer_obj.processed if consumer_obj else 0
        assigned = broker.get_assignment(current_topic, "notifications", cid)
        lag = 0
        for p in assigned:
            avail = get_partition_message_count(current_topic, p)
            committed = broker.storage.get_committed_offset(current_topic, "notifications", p)
            lag += max(0, avail - committed - 1)
        notifications_consumers_list.append({
            "id": cid,
            "partitions": assigned,
            "processed": processed,
            "lag": lag
        })
        
    groups_data = [
        {
            "name": "analytics",
            "mode": "balanced",
            "consumers": analytics_consumers_list
        },
        {
            "name": "notifications",
            "mode": "fanout",
            "consumers": notifications_consumers_list
        }
    ]
    
    # 4. Global Stats
    total_messages_current = broker.storage.count_messages(current_topic) or 0
    throughput = get_throughput()
    
    stats_data = {
        "total": total_messages_current,
        "throughput": throughput,
        "consumers": len(analytics_consumers) + len(notification_consumers)
    }
    
    # 5. Events from ring buffer
    with events_lock:
        events_list = list(events_buffer)
        
    return {
        "current": current_topic,
        "topics": topics_list,
        "lanes": lanes,
        "groups": groups_data,
        "stats": stats_data,
        "events": events_list
    }

@app.post("/api/publish")
def api_publish(req: PublishRequest):
    if broker is None or producer is None:
        raise HTTPException(status_code=500, detail="Broker not initialized")
    if broker.storage.get_num_partitions(req.topic) is None:
        raise HTTPException(status_code=400, detail=f"Topic '{req.topic}' does not exist")
        
    value = {"action": req.action}
    try:
        msg = producer.send(req.topic, value, key=req.key)
        record_publish()
        
        # Format and record the event
        text = f"PUBLISH  part={msg.partition} offset={msg.offset} key={msg.key or 'None'} {req.action}"
        record_event("publish", text)
        
        return {
            "ok": True,
            "partition": msg.partition,
            "offset": msg.offset
        }
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@app.post("/api/topics")
def api_create_topic(req: TopicCreate):
    if broker is None:
        raise HTTPException(status_code=500, detail="Broker not initialized")
    if req.partitions <= 0:
        raise HTTPException(status_code=400, detail="Partitions count must be greater than 0")
        
    try:
        broker.create_topic(req.name, num_partitions=req.partitions)
        # Register new topic groups for all consumers
        broker.join_group(req.name, "analytics", "A1")
        broker.join_group(req.name, "analytics", "A2")
        broker.join_group(req.name, "notifications", "N1")
        
        text = f"TOPIC    created \"{req.name}\" with {req.partitions} partitions"
        record_event("system", text)
        
        return {"ok": True}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@app.post("/api/select")
def api_select_topic(req: TopicSelect):
    global current_topic
    if broker is None:
        raise HTTPException(status_code=500, detail="Broker not initialized")
    if broker.storage.get_num_partitions(req.topic) is None:
        raise HTTPException(status_code=400, detail=f"Topic '{req.topic}' does not exist")
        
    current_topic = req.topic
    # Dynamically update topics of consumers so background threads query the correct topic
    for c in analytics_consumers + notification_consumers:
        c.topic = req.topic
        
    return {"ok": True}

@app.post("/api/reset")
def api_reset():
    global current_topic
    if broker is None or broker.storage is None:
        raise HTTPException(status_code=500, detail="Broker not initialized")
        
    try:
        with broker.storage._lock:
            broker.storage._conn.execute("DELETE FROM messages WHERE topic = ?", (current_topic,))
            broker.storage._conn.execute("DELETE FROM offsets WHERE topic = ?", (current_topic,))
            broker.storage._conn.commit()
            
        for c in analytics_consumers + notification_consumers:
            c.processed = 0
            
        with events_lock:
            events_buffer.clear()
            
        record_event("system", "RESET    pipeline cleared")
        return {"ok": True}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

if __name__ == "__main__":
    import uvicorn
    uvicorn.run("api:app", host="0.0.0.0", port=8000, reload=False)

import json
import random
import time
from datetime import datetime, timezone
import requests

SENSORS = [
    {"id": "sensor-1", "type": "temperature", "unit": "celsius", "min": 18, "max": 30},
    {"id": "sensor-2", "type": "humidity", "unit": "%", "min": 30, "max": 80},
    {"id": "sensor-3", "type": "pressure", "unit": "kPa", "min": 95, "max": 105},
    {"id": "sensor-4", "type": "co2", "unit": "ppm", "min": 400, "max": 1200},
]
url="http://127.0.0.1:8000/sensor_data"

def generate_event(sensor):
    return {
        "sensor_id": sensor["id"],
        "type": sensor["type"],
        "location": "factory-floor-1",
        "value": round(random.uniform(sensor["min"], sensor["max"]), 2),
        "unit": sensor["unit"],
        "timestamp": datetime.now(timezone.utc).isoformat()
    }

while True:
    for sensor in SENSORS:
        event = generate_event(sensor)
        response=requests.post(
            url=url,
            json=event,
            timeout=10
        )
        print(json.dumps(event))
        time.sleep(0.5)

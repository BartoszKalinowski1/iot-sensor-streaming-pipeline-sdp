import json
import random
import time
import uuid
from datetime import datetime, timezone
from confluent_kafka import Producer


producer = Producer({
    "bootstrap.servers": "localhost:19092"
})


topic = "iot-sensor-events"


def delivery_report(err, msg):
    if err is not None:
        print(f"Delivery failed: {err}")
    else:
        print(
            f"Delivered to {msg.topic()} "
            f"partition={msg.partition()} "
            f"offset={msg.offset()}"
        )


for i in range(100):
    event = {
        "event_id": str(uuid.uuid4()),
        "device_id": f"sensor_{random.randint(1, 5):03d}",
        "event_timestamp": datetime.now(timezone.utc).isoformat(),
        "temperature": round(random.uniform(15, 35), 2),
        "humidity": round(random.uniform(30, 90), 2),
        "battery_level": random.randint(10, 100),
        "location": random.choice(
            ["Warsaw", "Krakow", "Gdansk"]
        )
    }

    producer.produce(
        topic=topic,
        key=event["device_id"],
        value=json.dumps(event),
        callback=delivery_report
    )

    producer.poll(0)

    time.sleep(0.5)

producer.flush()

print("Finished producing 100 IoT events")

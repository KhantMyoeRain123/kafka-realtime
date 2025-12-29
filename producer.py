from fastapi import FastAPI, Request
from pydantic import BaseModel
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic
from contextlib import asynccontextmanager

class SensorData(BaseModel):
    sensor_id:str
    type:str
    location:str
    value:float
    unit:str
    timestamp:str
    
def sensor_data_type_topics():
    temperature_topic=NewTopic(
        topic="temperature",
        num_partitions=3,
        replication_factor=1,
    )
    humidity_topic=NewTopic(
        topic="humidity",
        num_partitions=3,
        replication_factor=1,
    )
    pressure_topic=NewTopic(
        topic="pressure",
        num_partitions=3,
        replication_factor=1,
    )
    co2_topic=NewTopic(
        topic="co2",
        num_partitions=3,
        replication_factor=1,
    )
    
    return [temperature_topic,humidity_topic,pressure_topic,co2_topic]

@asynccontextmanager
async def lifespan(app: FastAPI):
    config={
        # User-specific properties that you must set
        'bootstrap.servers': 'localhost:64548',

        # Fixed properties
        'acks': 'all'
    }
    admin_client=AdminClient({
        'bootstrap.servers': 'localhost:64548',
    })
    
    topics=sensor_data_type_topics()

    fs = admin_client.create_topics(topics)

    for topic, f in fs.items():
        try:
            f.result()  # blocks until done
            print(f"Topic {topic} created")
        except Exception as e:
            print(f"Failed to create topic {topic}: {e}")
    print("Setting up kafka producer...")
    producer=Producer(config)
    print("Producer created...")
    yield {'producer':producer}



app = FastAPI(lifespan=lifespan)

def delivery_callback(err, msg):
    if err:
        print('ERROR: Message failed delivery: {}'.format(err))
    else:
        print("Produced event to topic {topic}: key = {key:12} value = {value:12}".format(
            topic=msg.topic(), key=msg.key().decode('utf-8'), value=msg.value().decode('utf-8')))

@app.post("/sensor_data")
async def produce_sensor_data(data:SensorData, request:Request):
    producer=request.state.producer
    print(f"Id:{data.sensor_id}")
    print(f"Type:{data.type}")
    print(f"Location:{data.location}")
    print(f"Value:{data.value}")
    print(f"Unit:{data.unit}")
    print(f"Timestamp:{data.timestamp}")
    
    topic=data.type
    producer.produce(topic,value=str(data.value),key=data.sensor_id, callback=delivery_callback)
    producer.flush()
    print("Sensor data sent to kafka broker...")
from confluent_kafka import Consumer
from collections import deque
import time

def calculate_running_avg():
    config = {
        # User-specific properties that you must set
        'bootstrap.servers': 'localhost:64548',

        # Fixed properties
        'group.id':          'running-avg-group',
        'auto.offset.reset': 'latest'
    }
    consumer=Consumer(config)
    topics=["temperature","humidity","pressure"]
    consumer.subscribe(topics)
    
    MAX_WINDOW_LEN=10
    sensor_data_windows={
        "temperature":deque(maxlen=MAX_WINDOW_LEN),
        "humidity":deque(maxlen=MAX_WINDOW_LEN),
        "pressure":deque(maxlen=MAX_WINDOW_LEN),
        "co2":deque(maxlen=MAX_WINDOW_LEN)
    }
    
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                # Initial message consumption may take up to
                # `session.timeout.ms` for the consumer group to
                # rebalance and start consuming
                print("Waiting...")
            elif msg.error():
                print("ERROR: %s".format(msg.error()))
            else:
                window=sensor_data_windows[msg.topic()]
                window.append(float(msg.value()))
                avg=sum(window)/len(window)
                print("Consumed event from topic {topic}: key = {key:12} value = {value:12} avg={avg:.2f}".format(
                    topic=msg.topic(), key=msg.key().decode('utf-8'), value=msg.value().decode('utf-8'), avg=avg))
                #time.sleep(5.0) # simulates long running consumer operation
    except KeyboardInterrupt:
        pass
    finally:
        # Leave group and commit final offsets
        consumer.close()



if __name__=="__main__":
    calculate_running_avg()
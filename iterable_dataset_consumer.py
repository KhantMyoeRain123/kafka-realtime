import torch
from torch.utils.data import IterableDataset, DataLoader, get_worker_info
from confluent_kafka import Consumer

class SensorIterableDataset(IterableDataset):
    def __init__(self, kafka_config: dict, topic: str, samples_per_example: int):
        self.kafka_config = kafka_config
        self.topic = topic
        self.samples_per_example = samples_per_example

    def __iter__(self):
        consumer = Consumer(self.kafka_config)
        consumer.subscribe([self.topic])
        
        batch = []
        try:
            while True:
                msg = consumer.poll(1.0)
                if msg is None:
                    continue
                if msg.error():
                    print(f"Consumer error: {msg.error()}")
                    continue
                
                batch.append(float(msg.value()))
                
                if len(batch) == self.samples_per_example:

                    yield torch.tensor(batch)
                    batch = []
        finally:
            consumer.close()
            

def make_kafka_config():
    return {
    'bootstrap.servers': 'localhost:64548',
    'group.id': 'train-model-group',
    'auto.offset.reset': 'latest'
    }
    
def make_sensor_dataloader(topic:str,samples_per_example:int,batch_size:int):
    kafka_config=make_kafka_config()
    dataset=SensorIterableDataset(kafka_config=kafka_config,topic=topic,samples_per_example=samples_per_example)
    dataloader=DataLoader(dataset,batch_size=batch_size)
    return dataloader

def main():
    TOPIC="temperature"
    SAMPLES_PER_EXAMPLE=10
    BATCH_SIZE=1
    
    dataloader=make_sensor_dataloader(TOPIC,SAMPLES_PER_EXAMPLE,BATCH_SIZE)
    #here we train the machine learning model in real time
    for batch in dataloader:
        print(batch)
if __name__=="__main__":
    main()
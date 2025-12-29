# Real-Time IoT Sensor Data Pipeline

A toy distributed streaming architecture designed for factory floor monitoring. This system simulates telemetry from multiple sensors, ingests data via a REST API, and leverages **Apache Kafka** to power real-time analytics and Machine Learning workflows.

---

## 🏗️ System Architecture

The pipeline follows a decoupled producer-consumer pattern, ensuring high availability and scalability for high-frequency sensor data.



### Component Workflow:
1.  **Telemetry Source:** `generator.py` simulates physical sensor hardware.
2.  **Ingestion Layer:** `producer.py` (FastAPI) acts as a gateway, validating data and producing it to Kafka.
3.  **Message Broker:** Apache Kafka manages the data streams across partitioned topics.
4.  **Analytics Layer:** `running_avg_consumer.py` calculates rolling statistics.
5.  **ML Layer:** `iterable_dataset_consumer.py` streams data directly into PyTorch tensors.

---

## 🛠️ Components

### 1. Data Generator (`generator.py`)
Simulates the "Edge Device" layer. It generates synthetic data for four distinct sensor types:
* **Temperature** (18–30°C)
* **Humidity** (30–80%)
* **Pressure** (95–105 kPa)
* **CO₂** (400–1200 ppm)

**Frequency:** Sends a POST request every 0.5 seconds to the ingestion server.

---

### 2. Kafka Producer Gateway (`producer.py`)
A robust ingestion service built with **FastAPI**.

* **Topic Management:** Automatically creates Kafka topics on startup using the `AdminClient`.
* **Partitioning:** Each topic is configured with **3 partitions** to allow for horizontal scaling of consumers.
* **Validation:** Uses **Pydantic** models (`SensorData`) to ensure data integrity before publishing to the broker.

---

### 3. Analytics Consumer (`running_avg_consumer.py`)
This consumer provides immediate insight into the factory environment by maintaining a sliding window of recent readings.

* **Algorithm:** Uses a `collections.deque` with a `MAX_WINDOW_LEN` of 10.
* **Output:** Calculates the running average $\mu$ for each incoming signal:
    $$\mu = \frac{1}{n} \sum_{i=1}^{n} x_i$$



---

### 4. PyTorch ML Consumer (`iterable_dataset_consumer.py`)
A specialized consumer that bridges the gap between streaming data and Deep Learning.

* **`SensorIterableDataset`**: A custom PyTorch `IterableDataset` that polls Kafka topics in real-time.
* **Batching:** Collects a configurable number of samples (e.g., 10) to form a single example tensor for model training or inference.
* **Efficiency:** Designed for "Online Learning" where models update continuously as new data arrives.



---

## 🚀 Setup and Execution

### Prerequisites
* **Python 3.9+**
* **Apache Kafka** (running at `localhost:64548`)
* **Dependencies:** `fastapi`, `uvicorn`, `confluent_kafka`, `torch`, `requests`

### Installation
```bash
pip install fastapi uvicorn confluent-kafka torch requests
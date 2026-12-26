# Reflection Questions

## 1. How is Spark Streaming different from a Kafka consumer?

A Kafka consumer only reads messages, so I have to write the processing logic myself. Spark reads the stream as a DataFrame, processes it in micro-batches, and has built-in filtering, aggregation and parallel processing.

## 2. What role does Kafka play in this pipeline?

Kafka receives the transactions from the producer, stores them in a topic, and makes them available for Spark to read.

## 3. What role does Spark play?

Spark reads the events from Kafka, converts them from bytes to columns, keeps only the transactions above 300, and writes the results to the console.

## 4. Why separate data storage (Kafka) from computation (Spark)?

Each system can scale, fail or be updated without affecting the other. If Spark stops, Kafka keeps the events, so Spark can process them later. Several applications can also read the same data, and I can go back to historical events.
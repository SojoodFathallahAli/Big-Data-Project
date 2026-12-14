# UniPulse: University Student Activity Analytics

Big Data Engineering (10672333), Fall 2026, An-Najah National University.

Pipeline: OULAD student activity events -> Kafka -> Spark Structured Streaming (7-day window, watermark, HyperLogLog) -> MongoDB -> Spark SQL queries / dashboard.

## Data

- Dataset: Open University Learning Analytics Dataset (OULAD), file `studentVle.csv` (about 10.6M rows): https://analyse.kmi.open.ac.uk/open_dataset
- The full file is not in the repository because of its size. Place it at `data/raw/studentVle.csv`.
- A small random sample (5,000 rows) is in `data/sample/studentVle_sample.csv`. If you do not have the full file, copy the sample to `data/raw/studentVle.csv` for a quick test.

## Prerequisites

- Java 17, Python 3.11, Docker Desktop, IntelliJ IDEA with the Scala plugin (sbt downloads Spark automatically)
- `pip install pandas confluent-kafka`

## How to run

Run all commands from the project root.

1. Prepare the data:
   ```powershell
   python data_preperation/clean_data.py
   python data_preperation/generate_events.py
   ```
   `generate_events.py` writes `output/student_events.jsonl` (about 2 GB). For a quick test, stop it with `Ctrl+C` after a few hundred thousand lines.

2. Start Kafka and MongoDB, and create the topic:
   ```powershell
   docker compose up -d
   docker exec unipulse-kafka /opt/kafka/bin/kafka-topics.sh --create --topic student_activities --partitions 3 --replication-factor 1 --bootstrap-server localhost:9092
   ```

3. Start the streaming job (keep it running): run `src/main/scala/DataStreaming1.scala` in IntelliJ.
   On Java 17, if you get `InaccessibleObjectException`, add these VM options to the run configuration:
   ```
   --add-opens=java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/java.nio=ALL-UNNAMED --add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED --add-opens=java.base/java.lang.invoke=ALL-UNNAMED
   ```

4. In a second terminal, start the producer:
   ```powershell
   python data_preperation/kafka_producer.py
   ```
   The number of events and the delay between events are set at the top of the file.

5. Check the results in MongoDB:
   ```powershell
   docker exec unipulse-mongo mongosh --quiet --eval "db.getSiblingDB('unipulse').window_stats.find().limit(3).forEach(printjson)"
   ```

6. Analytical queries: run `src/main/scala/ReadWindowStats.scala` (Spark SQL over MongoDB).

7. HyperLogLog evaluation (exact vs approximate distinct counts): run `src/main/scala/HllEvaluation.scala`. It reads `data/processed/cleaned_studentVle.csv` and needs no Kafka or Docker.

8. Dashboard: python -m streamlit run dashboard.py

## Restart from scratch

```powershell
docker exec unipulse-kafka /opt/kafka/bin/kafka-topics.sh --delete --topic student_activities --bootstrap-server localhost:9092
docker exec unipulse-kafka /opt/kafka/bin/kafka-topics.sh --create --topic student_activities --partitions 3 --replication-factor 1 --bootstrap-server localhost:9092
docker exec unipulse-mongo mongosh --quiet --eval "db.getSiblingDB('unipulse').window_stats.drop()"
```

Then delete the folder `output/checkpoints` (keep `output/student_events.jsonl`).

## Note

The events file is ordered by course and then by date. When several courses are streamed together, the 2-day watermark can drop events of later courses. Stream one course at a time (for example AAA) or sort the events by `date` first.

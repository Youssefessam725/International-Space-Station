ISS LIVE TRACKER - TEAM PROJECT PACKAGE
=======================================

PROJECT OVERVIEW
----------------
This project uses a real-time ISS public API, Apache NiFi, Apache Kafka,
and Apache Spark Structured Streaming.

API:
https://api.wheretheiss.at/v1/satellites/25544

Kafka topic:
iss-positions

PROJECT SOFTWARE VERSIONS
-------------------------
Java: OpenJDK 21
Apache NiFi: 1.28.1
Apache Kafka: 3.9.2 (Scala 2.13, KRaft mode)
Apache Spark: 4.0.2
Python: 3.12
Spark Kafka connector:
org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.2

PACKAGE CONTENTS
----------------
NiFi/
  ISS_Live_Tracker_Final.json
  Exported NiFi flow definition. Import this into NiFi.

Spark/
  iss_stream.py
  Spark Structured Streaming application.
  Checkpoint paths in this packaged copy are based on the user's home
  directory, so teammates should create the iss-project directory first.

Kafka/
  kafka_topic_creation_command.txt
  kafka_topic_details.txt

Fallback_Data/
  Four saved ISS API JSON responses for fallback/replay testing.

Evidence/
  Screenshots and written test results from project development.

Presentation/
  ISS_Live_Tracker_Presentation.pptx

REQUIREMENTS
------------
Install Java 21, NiFi 1.28.1, Kafka 3.9.2, Spark 4.0.2,
Python 3, and the Python packages/dependencies required by Spark.

The Kafka connector version and Scala suffix must match the installed
Spark and Scala versions.

BASIC SETUP
-----------
1. Start Kafka in KRaft mode.
2. Create the Kafka topic named iss-positions using the command in
   Kafka/kafka_topic_creation_command.txt.
3. Start NiFi and open:
   https://localhost:8443/nifi
4. Import the exported flow from the NiFi folder.
5. Review the imported processors and connections before starting them.
6. IMPORTANT: The Get Fallback ISS Records processor uses a local
   directory path. Change its Input Directory property to the actual
   fallback replay folder on your own computer.
7. Start the NiFi flow.
8. Run the Spark application using the command below.

SPARK RUN COMMAND
-----------------
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.2 iss_stream.py

Run this command from the directory containing iss_stream.py.
The Spark application reads from localhost:9092 and topic iss-positions.

FILTER RULE
-----------
The NiFi RouteOnAttribute processor keeps records where latitude >= 0
(northern hemisphere) and routes records with latitude < 0 to unmatched.

The controlled filter test used four saved genuine ISS API responses:
1 kept and 3 dropped.

FALLBACK DATA NOTE
------------------
Three of the saved fallback samples have negative latitude and are
therefore rejected by the northern-hemisphere filter. The positive
sample is available for testing a record that passes the filter.

TESTING EVIDENCE
----------------
The Evidence folder contains screenshots and test notes for source
ingestion, filtering, Kafka publishing, Spark processing, fallback,
and back-pressure.

A controlled back-pressure test was successful: the NiFi queue reached
the configured threshold of 5 while the upstream processor continued
running.

A Kafka persistence test was also performed: after WSL shutdown and
restart, Kafka started and the existing iss-positions topic was present.
A fresh end-to-end consumer check after that restart was not completed.

IMPORTANT
---------
This ZIP contains project files and evidence, not the installed
software, Kafka broker data, NiFi credentials, or Python virtual
environment.

Each teammate should use their own local installation and update
machine-specific paths before running the flow.

Do not share personal NiFi login credentials.

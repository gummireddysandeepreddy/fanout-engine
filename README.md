# High-Throughput Distributed Fan-Out Engine

A high-performance Java application designed to ingest large flat files (JSON) and fan-out data to multiple downstream sinks (REST, gRPC, MQ, Database) with configurable throttling and resilience.

## 1. Setup & Execution Instructions

### Prerequisites
* **Java 21** (Required for Virtual Threads)
* **Maven 3.8+**

### Building the Project
Clone the repository and build the executable JAR:
```bash
mvn clean package

```

### Running the Application

Ensure your configuration file (`config.json`) and input data are ready.

```bash
java -jar target/fanout-engine-1.0-SNAPSHOT.jar

```

*By default, the application looks for `src/main/resources/config.json`.*

### Running Tests

To verify the transformation logic and retry mechanisms:

```bash
mvn test

```

---

## 2. Architecture Overview 

The system follows a **Producer-Consumer** architecture designed for non-blocking I/O.

1. **Ingestion Layer (Producer):**
* Streams the input file using Jackson `JsonParser` to handle datasets larger than available memory (100GB+).
* Pushes records to the orchestrator.


2. **Orchestrator (The Valve):**
* Controls **Backpressure** using a `Semaphore`.
* Spawns a **Virtual Thread** for each record to ensure high concurrency without the overhead of OS threads.


3. **Transformation Layer (Strategy Pattern):**
* Converts the generic `DataRecord` into specific formats:
* **REST:** JSON String
* **gRPC:** Protobuf-simulated Bytes
* **MQ:** XML String
* **DB:** Map/Avro




4. **Distribution Layer (Sinks):**
* Each sink (REST, gRPC, etc.) operates independently.
* **Rate Limiting:** Implemented via a Token Bucket algorithm (Semaphore-based).
* **Resilience:** Retries failed requests up to 3 times with exponential backoff simulation.



---

## 3. Design Decisions 

### Concurrency Model: Java 21 Virtual Threads

* **Choice:** I chose `Executors.newVirtualThreadPerTaskExecutor()` instead of a traditional fixed thread pool.
* **Reasoning:** The workload is I/O-bound (waiting for network responses from sinks). Virtual threads allow us to handle thousands of concurrent network requests ("sinks") with a very small memory footprint compared to Platform threads. This ensures linear scalability with CPU cores.



### Backpressure Strategy

* **Problem:** Virtual threads are so cheap that reading a 1GB file could spawn 1 million threads instantly, causing an OutOfMemory (OOM) error on the heap.
* **Solution:** I implemented a **Semaphore-based Valve** (`Semaphore backpressureValve = new Semaphore(2000)`).
* The file reader must acquire a permit before submitting a task.
* If downstream sinks are slow (throttled), permits are not released, causing the file reader to pause.
* This guarantees the application runs with a small heap (`-Xmx512m`) regardless of input size.





### Design Patterns

* **Strategy Pattern:** Used for `Transformer` logic, allowing new formats (e.g., CSV, YAML) to be added without modifying the core engine.
* **Template Method:** Used in `BaseSink` to enforce the Retry and Rate-Limiting logic across all sink types while keeping specific I/O logic abstract.

---

## 4. Assumptions 

1. **Input Format:** The input is assumed to be a valid JSON array of objects.
2. **Network Simulation:** Since actual endpoints are not provided, network latency (10-50ms) and random failures (5% chance) are simulated to demonstrate the resilience logic.
3. **Protobuf/Avro:** Since we are not generating actual `.class` files from schemas, the binary transformation is simulated by converting JSON to bytes and adding headers.

---

## 5. AI Usage & Prompts 

The following prompts were used with an AI coding partner to assist in the development of this solution:
``` 
1. "Help me to implement assignment ... use Java 21 ... Maven ... and tackle the json file"
2. "Build the ingestion layer" (Focusing on streaming logic)
3. "Move to the transformation layer" (Focusing on Strategy pattern)
4. "Build the sinks" (Focusing on throttling and resilience)
5. "Build the orchestrator" (Focusing on Virtual Threads and Backpressure)
6. "Generate unit tests" (Focusing on Mockito and JUnit)

```

### Final Next Step
You have the complete codebase, configuration, tests, and documentation.
1.  **Run** `mvn clean package`.
2.  **Verify** the tests pass.
3.  **Commit** to GitHub with the message: *"Initial commit: Fan-Out Engine implementation with Virtual Threads"*.

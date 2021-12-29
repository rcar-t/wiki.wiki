### Stream Processing 
A Flink application may consume real-time data from streaming sourcces such as message queues or distributed logs (i.e. Apache Kafka or Kinesis). Flink can also consume bounded, historic data from a variety of data sources. 

| Types of Processing        | Description |
| ----------- | ----------- |
| Bounded Streams| Batch Processing: <br>The entire dataset is ingested before producing any results, therefore able to sort the data, compute global statistics, or produce a final report that summarises all the inputs. |
| Unbounded Streams | Stream Processing: <br>Input never ends, data is therefore continuously processed as the data arrives. |

Dataflows can start with one or more sources, and end in one or more sinks. 

```
val lines = env.addSource(FlinkKafkaConsumer())     // Source
val events = lines.map { lines -> parse(line) }     // Transformation
val stats = events                                  // Transformation
    .keyBy { events -> event.id }
    .timeWindow(Time.seconds(10))
    .apply(MyWindowAggregateFunction())
stats.addSink(NewSink())                            // Sink
```

### Parallel Dataflows 
Programmes in Flink are inherently parallel and distributed, a.k.a. parallel instances of a given operator will execute independently in separate threads. 

A stream has one or more stream partitions; each operator has one or more operator substasks. Operator subtasks are independent of one another, and execute in different threads and possibly on different machines or containers. 

Streams can transport data between two operators in a one-to-one pattern, or in a redistributing pattern. 

|  |  |
| ----------- | ----------- |
| One-to-one| Partitioning and ordering of the elements are preserved. |
| Redistributing streams | Partitioning of streams are changed. <br> - Each operator subtask sends data to different subtasks, depending on the selected transformation. <br> - Ordering among the elements is only preserved within each pair of sending and receiving subtasks. |


### Timely Stream Processing 
Use cases: 
* For re-processing historic data with the same code that is used o process live data to produce deterministic, consistent results
* For focusing on the order in which events occurred, rather than the order in which they are delivered for processing.

Timely stream processing uses the event time timestamps that are recorded in the data stream, rather than using the clocks of the machines processing the data. 

### Stateful Stream Processing 
For when the handling of one event depends on the accumulated effect of all the events that came before it. 
e.g. counting events per minute to display on a dashboard, or computing features for a fraud detection model.  

### Useful references
- Apache Flink Tutorial: <https://riptutorial.com/apache-flink>
- Apache Flink Documentation: <https://nightlies.apache.org/flink/flink-docs-master/docs/learn-flink/overview/>
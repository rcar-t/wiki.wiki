## What is State? 
Stateful operations remember information across multiple events. Stateful stream processing allows for more sophisticated stream processing applications (e.g. join input streams, grouping or aggregating data records).

#### State Stores 
Used by stream processing applications to store and query data. Every task in Kafka streams embeds one or more state stores that can be accessed via APIs to store and query data for processing.  State stores are copies of events that are in the topic that the table is built from. 

#### Fault Tolerance 
State stores in Kafka Streams are either persistent of in-memory; both types are backed by changelog topics for durability.If Kafka Streams detects a stateful node and it determines that data is missing, it will restore from the changelog topic. 

In-memory stores don't retain records across restarts i.e. changelog topic is fully restored after restart. Persistant state stores may need little to no restoration. 

###### Stand-by tasks 
Defined by `num.standby.replicas`. When `num.standby.replicas > 0`, Kafka Streams designates another application instance as a standby. Standby instances keeps a mirrored store in sync with the original by reading from the changelog; if a primary instance goes down, standby takes over immediately. This reduces the time it takes for a full restore of stateful operations. 

###### Compaction
Changelog topics use compaction, where the oldest records for each key are deleted, safely leaving the most recent record, so that changelog topics won't endlessly grow in size. 

## KStream
KStream represents a partitioned record stream. 
```
val builder = StreamBuilder()
val table = builder.stream("input-topic", Consumed.with(Serdes.String(), Serdes.String())
```
If SerDes are not specified explicitly, default SerDes from the configuration are used. 

## KTable 
KTable represents the latest value of each record (backed by a state store). Ability to look up current values of data records by keys through join operations and interactive queries. 

The local KTable instance of every application instance will be populated with data from only a subset of partitions of the input topic. All topic partitions are read and processed across all application instances collectively. 
```
val builder = StreamBuilder()
val table = builder.table("input-topic", Consumed.with(Serdes.String(), Serdes.String())
```

To execute interactive queries against the table, you must provide a name for the table, or the internal state store that backs the table. 

## GlobalKTable
Local GlobalKTable instance of every application instance will be populated with data from all the partitions of the input topic. 

To execute interactive queries against the table, you must provide a name for the table, or the internal state store that backs the table. 

|**Advantages** | **Disadvantages** | 
|-------------|-------------| 
| More convenient and/or efficient joins: <br>(1) global tables allow `star joins`, <br>(2) support 'foreign-key' lookups, <br>(3) are more efficient when chaining multiple operations, and <br>(4) input data does not need to be co-partitioned when joining against a global table. | Increased local storage consumption compared to KTable because the entire topic is tracked  |
| Can be used to broadcast information to all running instances of your application | Increased network and Kafka broker load compared to KTable because the entire topic is being tracked.|
> Foreign key lookups: ability to look up data by both keys and values 
```
val builder = StreamBuilder()
val table = builder.globalTable("input-topic", Consumed.with(Serdes.String(), Serdes.String())
```

## Joins
|Join operands|Type|(Inner) Join|Left Join|Outer Join|
|-----|-----|-----|-----|-----|
|KStream-to-KStream|Windowed|Supported|Supported|Supported|
|KTable-to-KTable|Non-Windowed|Supported|Supported|Supported|
|KTable-to-KTable Foreign-Key Join|Non-windowed|Supported|Supported|Not Supported|
|KStream-to-KTable|Non-Windowed|Supported|Supported|Not Supported|
|KStream-to-GlobalKTable|Non-Windowed|Supported|Supported|Not Supported|
|KTable-to-GlobalKTable|N/A|Not Supported|Not Supported|Not Supported|

#### Co-partitioning requirements 
1. Input topics of the join (both left and right) must have the **same number of partitions**
2. All applications that write to the input topics must have the same partitioning strategy - so that records with the same key are delivered to the same partitioner. 

KStream-KStream, KTable-KTable, and KStream-KTable joins are performed based on the keys of records (`leftRecord.key == rightRecord.key`). Co-partitioning ensures that input records with the same key from both sides of the join are delivered to the same stream task during processing. 

Co-partitioning is not required when performing KTable-KTable Foreign-Key joins and GlobalKTable joins. 
* GlobalKTable's underlying changelog stream are made available to each KafkaStreams instance, & KeyValueMapper allows for non-key based jons from the KStream to the GlobalKTable
* Kafka Streams internally ensures co-partitioning for Foreign-Key joins 

### Useful references
- Kafka Streams documentation: <https://kafka.apache.org/30/documentation/streams/developer-guide/dsl-api.html>
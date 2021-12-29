Kafka Streams is a library for developing applications for processing records from topics in Apache Kafka. Kafka Streams application processes record streams through a [topology](#processor-topology) of stream processors. 

| Term        | Definition |
| :-----------: | ----------- |
| Stream| Unbounded, continuously updating data set; ordered, replayable and fault tolerant sequence of immutable data records|
| Data Records| Key-Value pairs|

Processor logic can be designed through High-Level Streams DSL or Low-Level Processor API. 
The Streams API provides common data transformation operations like map, filter, join and aggregations. For example: 
```
val builder = StreamsBuilder()
builder.stream("widgets", Consumed.with(stringSerde, widgetSerde))
       .filter{ key, value -> widget.colour.equals("red") }
       .to("widgets-red", Produced.with(stringSerde, widgetSerde))
```

Processor API allows developers to define custom processors and interact with state stores. 

## Processor Topology
Directed Acyclic Graph (DAG) of stream processors (nodes) are connected to streams (edges) 
![Kafka_Topology_Graph](uploads/2d32ea458991a329db63503a9f9d02cc/Kafka_Topology_Graph.png)

#### Streams Processor 
A node in the processor topology. Processing step to transform data in streams by receiving one input record at a time from its upstream processor in the topology, applying its operation to it and subsequently produce one or more output records to its downstream processor 

Source Processor 
* Produces an input stream to its topology from one or more multiple Kafka topics by consuming records from these topics and forwarding them to its downstream processors 
* Does not have any upstream processors. 

Sink Processor 
* Sends received records from its up-stream processors to a specific Kafka topic
* Does not have any downstream processors.

## Data Serialisation 
Used to serialise from object to bytes or to deserialise from bytes to object. 
```
val customSerde = Serdes.serdeFrom(CustomSerializer<T>(), CustomDeserializer<T>())
```
```
val stream: KStream<String, CustomObject> = streamBuilder.stream("topic", 
    Consumed.with(Serdes.String(), customSerde))
```
Pre-existing serdes: String, Integer, Double, Float, Long, Bytes, ByteArray, ByteBuffer, UUID, Void

Additional Serdes available: 
* Avro
    * SpecificAvroSerde
    * GenericAvroSerde
* Protobuf
    * KafkaProtobufSerde
* JSONSchema
    * KafkaJsonSchemaSerde

### Useful references
- Kafka Streams documentation: <https://kafka.apache.org/30/documentation/streams/core-concepts>
- Confluent Kafka Streams Tutorial: <https://www.youtube.com/playlist?list=PLa7VYi0yPIH35IrbJ7Y0U2YLrR9u4QO-s>
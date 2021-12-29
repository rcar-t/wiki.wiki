## Kafka Streams Configuration 
Default Kafka Streams can be configured. An example is shown below (written in Spring Boot) 
```
@Bean (name = [KafkaStreamsDefaultConfiguration.DEFAULT_STERAMS_CONFIG_BEAN_NAME]
fun kStreamsConfig(): KafkaStreamsConfiguration = 
    KafkaStreamsConfiguration(
        mapOf(
            BOOTSTRAP_SERVERS_CONFIG to "localhost:9092",
            DEFAULT_KEY_SERDE_CLASS_CONFIG to Serdes.String().javaClass,
            DEFAULT_VALUE_SERDE_CLASS_CONFIG to Serdes.String().javaClass
        )
    )
```

<br>Below is a non-exhaustive list of properties for configuring Kafka Streams instances

|**Property** | **Usage** | 
|-------------|-------------| 
| default.key.serde | Name of the serialiser/deserialiser that will be used to read the key of the record. e.g. `Serdes.String().javaClass` to read keys in String. The class declared here will be used by default if not declared when creating an instance of stream/table. |
| default.value.serde | Name of the serialiser/deserialiser that will be used to read the value of the record. e.g. `Serdes.String().javaClass` to read values in String. The class declared here will be used by default if not declared when creating an instance of stream/table.|
| max.task.idle.ms.config | Controls whether joins/merges may produce out of order results. Maximum amount of time in milliseconds in which a stream task will stay idle to wait for producers to send additional records and avoid potential out-of-order record processing across multiple input streams. Default is 0. |
| cache.max.bytes.buffering | Maximum number of memory bytes to be used for buffering across all threads. Can control the amount of updates sent by kTables, lower cache memory = more updates. |
| state.dir | Directory location for state store. |
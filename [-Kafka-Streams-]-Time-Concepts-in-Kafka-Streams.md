## Time Concepts
|**Type of Time** | **Description** | 
|:-------------:|-------------| 
| Event Time  | The time when the event/data record occurred. Current wall-clock tome of the Producer environment is appended appended to the log. (Kafka Streams automatically sets this field if the user does not) |
| Processing Time | Time where the event/record is being processed by the stream processing application. |
| Ingestion Time| Current wall-clock time of the Broker environment when the event/record is stored into a topic partition or Kafka Broker |

Timestamp appended to the record can be configured through Kafka. Kafka will choose to process events with the smallest timestamp (earliest). 
Kafka uses the `TimeStampExtractor` interface to get the timestamp. A custom Timestamp Extractor interface can be implemented to use a timestamp in the event "payload" (e.g. the event key or value)

```
class OrderTimestampExtractor: TimestampExtractor {
    override fun extract(record: ConsumerObject<Any, Any>, partitionTime: Long): Long {
        val order: Order = record.value() as Order
        return order.time
    }
}
```
```
val stream: KStream<String, Order> = builder.stream(
    inputTopic, 
    Consumed.with(Serdes.String(), orderSerde)
            .withTimestampExtractor(new OrderTimestampExtractor()))
```

#### Stream Time 
The largest timestamp seen so far in the stream - timestamp per record progresses the stream time. Stream time only moves forward and never backwards, even if an out-of-order event arrives. 

Timestamps of event records are therefore leveraged by time-dependent operations (e.g. window operations). For windowing operations, event timestamps govern the opening and closing of windows, and defines how long a window remains open, completely detached from wall-clock time.
![Time-concepts-Stream-time](uploads/40427ed70df6547e10f8cec7564cb2c8/Time-concepts-Stream-time.png) 

###### Out-of-order Input 
Occurs when event time is smaller than stream time, but still within the window time (plus grace period). Out-of-order records are accepted and processed.

Out-of-order records depends on the type of time semantics that are being used to process the records. Record timestamp based on processing time, by definition cannot be late or out-of-order. 

###### Late Inputs 
Out-of-order events that arrive outside of the grace period are considered late, and are ignored and not processed. 

Delay of an event is determined by `stream_time - event_time`, or how far after the current stream time did the late event arrive. 

![time-concepts-late-input](uploads/448d6948cb170eabd0ca0c21934b40a8/time-concepts-late-input.png)

## Windowing 
There are four types of windows in Kafka Streams: [Hopping](#hopping-window), [Tumbling](#tumbling-window), [Session](#session-window), and [Sliding](#sliding-window). 

#### Hopping Window
Fixed-sized overlapping windows. 

Hopping windows are defined by the window's size, and it's advanced interval. Advanced intervals specify how much a window moves forward relative to the previous one. If `advance_size < window_size`, windows will overlap, and it might result in duplicates. 

```
val windowSize = Duration.ofMinutes(5)
val advanceSize = Duration.ofMinutes(1)

val hoppingWindow = TimeWindows.ofSizeAndNoGrace(windowSize).advanceBy(advanceSize)
stream.groupByKey().windowedBy(hoppingWindow).count()
```
i.e. Every one minute(advance size), the window will shift to the next 5 minute window. 

#### Tumbling Window
Fixed size, non-overlapping, gap-less windows. 

Tumbling windows are defined by their window's size. Window size is equal to its advanced intervals. There will be no overlapping windows or results. 
```
val windowSize = Duration.ofMinutes(3)

val tumblingWindow = TimeWindows.ofSizeAndNoGrace(windowSize)
stream.groupByKey().windowedBy(tumblingWindow).count()
```

#### Session Window
Sessions represent a period of activity separated by a defined gap of inactivity. Any events processed that fall within the inactivity gap of any existing sessions are merged into the existing sessions. If an event falls outside the session gap, a new session will be created. 

Session boundaries are determined by the event itself, and sessions will continue to grow as long as new events come it. 
```
val inactivityGap = Duration.ofMinutes(3)

stream.groupByKey().windowedBy(SessionWindows.ofInactivityGapWithNoGrace(inactivityGap)).count()
```

#### Sliding Window
Fixed window that slides continuously over the time axis. Two records are said to be included in the same window if the difference of their timestamps is within the window size. 

In Kafka Streams, sliding windows are used only for join operations that can be specified through the `JoinWindows` class.
```
val timeDifference = Duration.ofSeconds(2)
val gracePeriod = Duration.ofMillis(500)

stream.groupByKey()
      .windowedBy(SlidingWindows.ofTimeDifferenceAndGrade(timeDifference, gracePeriod))
      .count()
```

Grace period is the amount of time to accept new records that come in after the window has already ended. 

### Useful references
- Kafka Streams documentation: <https://kafka.apache.org/0102/documentation/streams/developer-guide>
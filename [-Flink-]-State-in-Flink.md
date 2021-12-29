# What is State? 
State is the storing/remembering of information across multiple data records in a stream; vs other operations in a dataflow that looks at one individual record at a time. 

Use cases: 

|  |  |
| ----------- | ----------- |
| Searching for event patterns | State stores the sequence of events encountered so far.|
| Aggregating events per minute/hour/day | State holds pending aggregates. |
| Training a machine learning model over a tream of data points | State holds the current version of the model parameters  |
| Historic data needs to be managed | State allows efficient access to events that occurred in the past. |

### Keyed State 
Keyed state can be thought of as an embedded key/value store and can only be accessed on keyed streams. The state is partitioned and distributed strictly together with streams that are read by the stateful operators. 

i.e. When a stream is partitioned by key, each key has its own state. 

A key has to be defined to use a Keyed Stream and Keyed States. Keys can be specified using the `keyBy(KeySelector)` (or `keyByKotlin { it.key }` in flink-jobs)

##### ValueState<T\>
ValueState keeps a value that can be updated and retrieved. The value can be set using `update(T)` and retrieved using `value()`.
```
@Transient private lateinit var seen: ValueState<Boolean>
.
.
.
override fun open(parameters: Configuration?) {
    seen = runtimeContext.getState(
        ValueStateDescriptor("seen", TypeInformation.of(Boolean::class.java)
    ))
}
```
```
e.g. if (seen.value() == null) seen.update(true)
```
##### ListState<T\>
This keeps a list of element. Elements can be appended using `add(T)` or `addAll(List<T>)`, and retrieved as an Iterable with `get()` (returns `Iterable<T>`). The list can also be overrided with `update(List<T>)`
```
@Transient private lateinit var words: ListState<Boolean>
...

override fun open(parameters: Configuration?) {
    words = runtimeContext.getState(
        ListStateDescriptor("seen", TypeInformation.of(String::class.java)
    ))
}
```

##### ReducingState<T\>
Reducing state keeps a single value that represents the aggregation of all values added to the state. Interface is similar to `ListState`, where elements are also added with `add(T)`, however, once added, the elements are reduced to an aggregate using a specified ReduceFunction.
```
@Transient private lateinit var sum: ReducingState<Long>
...

override fun open(parameters: Configuration?) {
    sum = runtimeContext.getReducingState(
        ReducingStateDescriptor(
            "test",
            { value1, value2 -> value1 + value2 }, 
            Long::class.java
        ) )
}
``` 

##### AggregatingState<IN, OUT>
Aggregating state keeps a single value that represents the aggregation of all values added to the state. Unlike the `ReducingState`, the aggregate type may be different from the type of elements that are added to the state. Elements are added using `add(IN)`and aggregated using a specific `AggregateFunction`

```
@Transient private lateinit var sum: AggregatingState<Tuple2<String,Integer>, Integer>
...

override fun open(parameters: Configuration?) {
    test = runtimeContext.getAggregatingState(
        AggregatingStateDescriptor("sum",
            object: AggregateFunction<Tuple2<String, Int>, Int, Int> {
                override fun createAccumulator(): Int = 0
    
                override fun add(value: Tuple2<String, Int>, accumulator: Int): Int = accumulator + 1
    
                override fun getResult(accumulator: Int): Int = accumulator
    
                override fun merge(a: Int, b: Int): Int = a + b
            }, BasicTypeInfo.INT_TYPE_INFO
        )
    )
}
```
##### MapState<UK, UV>
MapState keeps a list of mappings of key-value pairs. Mappings are added using `put(UK, UV)` or `putAll(Map<UK, UV>`, and can be retrieved using `entries()`, `keys()`, and `values()`. `isEmpty()` can be used to check if the map contains any key-value mappings. 
```
@Transient private lateinit var mapState: MapState<String, Long>
...

override fun open(parameters: Configuration?) {
    mapState = runtimeContext.getState(
        MapStateDescriptor("mapState", String::class.java, Long::class.java)
    )
}
```


##### Keyed State Example
To visualise how state works within process functions - this is a simple process function to remove duplicates in the elements. 
```
val elements = arrayOf(
    mapOf( 1 to "a"),
    mapOf( 2 to "b"),
    mapOf( 3 to "c"),
    mapOf( 4 to "d"),
    mapOf( 5 to "e"),
    mapOf( 6 to "f"),
    mapOf( 7 to "g"),
    mapOf( 8 to "h"),
    mapOf( 9 to "i"),
    mapOf( 1 to "a"),
    mapOf( 2 to "b"),
    mapOf( 3 to "c"),
    mapOf( 4 to "d"),
    mapOf( 5 to "e"),
    mapOf( 6 to "f"),
    mapOf( 7 to "g"),
    mapOf( 8 to "h"),
    mapOf( 9 to "i"),
)

val env = StreamExecutionEnvironment.getExecutionEnvironment()
val stream = env.fromElements(*elements)
    .keyByKotlin { it.keys }
    .process(object : KeyedProcessFunction<Set<Int>, Map<Int, String>, Map<Int, String>>() {
        @Transient private lateinit var seen: ValueState<Boolean>
        override fun processElement(value: Map<Int, String>, ctx: Context, out: Collector<Map<Int, String>>) {
            println("${value.keys}, ${value.values}, ${seen.value()}")
            if (seen.value() == null || !seen.value()) {
                out.collect(value)
                seen.update(true)
            }
        }

        override fun open(parameters: Configuration?) {
            seen = runtimeContext.getState(ValueStateDescriptor("seen", TypeInformation.of(Boolean::class.java)))
        }
    })
    .print()

env.execute()
```

Output: 
```
[2], [b], null
[6], [f], null
[3], [c], null
[1], [a], null
[4], [d], null
[9], [i], null
12> {2=b}
5> {9=i}
2> {6=f}
11> {3=c}
[9], [i], true
[7], [g], null
[5], [e], null
9> {1=a}
1> {4=d}
12> {5=e}
11> {7=g}
[8], [h], null
[2], [b], true
[3], [c], true
[5], [e], true
[7], [g], true
[4], [d], true
[1], [a], true
2> {8=h}
[6], [f], true
[8], [h], true
```

### Useful references
- Apache Flink Documentation: <https://nightlies.apache.org/flink/flink-docs-master/docs/dev/datastream/fault-tolerance/state/>
- ReducingState example (Java): <https://github.com/TungFung/demo-flink/blob/3783d71f57294054c1dabc7c3fd218c2c50f2cea/src/main/java/com/example/state/ReducingStateExample.java>
- AggregatingState example (Java): <https://github.com/onyourhead/flink_demo/blob/0272fbfba7b4d62c5a46ceedf1ec3d052347f06b/flink_state/src/main/java/basic/keyedstate/AggregatingStateDemo.java>
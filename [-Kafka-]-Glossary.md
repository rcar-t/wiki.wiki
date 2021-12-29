## Producer
Application that you write to get data into a Kafka Cluster. Producers write into [brokers](#broker). 

#### Partitioning in Producers 
Producers use a partitioning strategy to assign a message to a partition. 
1. Load Balancing
2. Semantic Partitioning 
3. Default Partitioning Strategy: `hash(key) % number_of_partitions`
    * When order of events is important, partitions can be ordered by key. 
    * Producer hashes the key, mod (%) by the total number of partitions -> result is the partition number that the record is going to be written to. 
    * Same key is always going to be written to the same partition, as long as the number of partition is held constant. When there is no key, the record is assigned by round robin - partitions always stay even in this case. 
4. Custom partitioner is possible. 
When `producer.send()` is called, the data is serialised, then partitioned. 

![Kafka-Producer](uploads/bedf0111434e57c947a6405c475c0ee7/Kafka-Producer.png)

#### Acknowledgement from Brokers 
Producers can wait for a configurable amount of acknowledgements after sending a record, to verify that the data sent has indeed been received by the broker. 
* Acks 0 (NONE): doesn't wait for the data to have been written. A successful Network TCP connection can be identified but unsure of what happens within Kafka. 
    * Low latency with risk of data loss occasionally 
    e.g. if disc is full, it could result in an error, but the error will not be received by the producer. 
* Acks 1 (LEADER): only the leader will acknowledge that the message has been written. 
* Acks 1 (ALL): record is written into the leader and all of the replicas 
    * More latency but more safety
    
#### Delivery Guarantees 
|||
| ----------- | ----------- |
| At most once | Very important to not do some things twice but it is okay to miss some things. Result: some records might get lost. |
| At least once | Everything must get through, but might accidentally double up sometimes. Result: might have duplicates. <br> Good for Idempotent Producers, where reading and processing many time create the same result, e.g. flipping the light switch - flipping the switch on twice is okay. |
| Exactly once | Will not miss messages, will not produce duplicates. |

## Broker
Each broker has its own local storage. Brokers are networked together and act together as a single Kafka cluster. Brokers manage partitions, i.e. storage and pub/sub (publishing and subscription)

Each partition has a configurable number of replicas (i.e. replication factor; typically 3). 
* One partition is called a leader, others are called followers. 
* When a record is being produced to a partition, it being produced to the leader (producer is connecting to the broker that has the lead partition)
* Follower partitions reach out to the leaders to scrape the new messages that they got. 
![Kafka-Brokers](uploads/c9b541b77b164169e3a1b2aa5af6866b/Kafka-Brokers.png)

## Consumer 
Reads data from the [topic](#topic), and inflowing messages are automatically retrieved. The consumer often processes the data and acts as a producer and puts the results into a different place in Kafka. 

Consumer offset keeps track of the last message read (i.e. Consumer Offsets), and this is stored in a special topic. Each  topic can have multiple consumers. 

#### Consumer Groups 
Every consumer is a consumer group in Kafka. Additional instances of a consumer can be added. Kafka autobalances the load to each consumer instances, and rebalances when new instances are added, or when an instance crashes.

## Zookeeper 
Kafka uses Zookeepers to 
* manage consensus on a few pieces of distributed state, 
* store authorisation information that an access control lists, as well as 
* management of failures: 
    * Manages the replication of data within the cluster 
    * In the event where a broker dies, zookeeper is also in charge of wo in the cluster now takes over the responsibility for that data. 

Results in the decoupling of the producers and the consumers, no knowledge of each other. 
![Zookeeper](uploads/1b6a612fe128817f4a839d64482e14b8/Zookeeper.png)

## Topic 
Topics are streams of "related" messages/events in Kafka. It can be considered a changelog or a sequence of events. 

#### Partition
Topics can be broken down into various pieces called partitions, and these partitions are allocated to different brokers in the cluster. Every partition has its own unique offset space. 

Partition is the changelog. It follows strict ordering: previous messages are immutable events, and new messages are put at the end. 
![Partition](uploads/a60be4c292e39a603a9e21c0b60bfe62/Partition.png)

**Partition Leadership and Replication - Data Retention Policy:**

By default, data is retained for one week (7 days). This can be set globally or per topic. 

#### Segments 
Segments are individual files on discs on the broker. Each partition can be broken up into multiple segments. 
![Segments-1](uploads/3d4fcad037909ea2805bc880d287285a/Segments-1.png)
![Segments-2](uploads/87cc06abb3f441b46068f2e6bef28c4f/Segments-2.png)

## Cluster 
The Cluster makes decisions about where the partitions are going to lie in the broker automatically, but does not keep track of the size of the partitions, or move them around if one broker gets overloaded as topics get created and destroyed. 

## Message
A Kafka message is a key-value pair. Every message has a timestamp that will be generated if not provided. 
![Message](uploads/59acb007c90e8c2419683abcb6c87b34/Message.png)

### Useful references
- Kafka Fundamentals Youtube Playlist: <https://www.youtube.com/playlist?list=PLa7VYi0yPIH2PelhRHoFR5iQgflg-y6JA>

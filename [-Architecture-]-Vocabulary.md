# Service Discovery
Service discovery is the process of automatically detecting devices and services on a network. It helps to reduce configuration efforts by users who are presented with compatible resources, e.g. bluetooth-enabled printer. It works by devices connecting through a common language on a network, allowing devices/services to connect without any manual intervention. 

Service Discovery Protocol (SDP) is a network standard that accomplishes detection of networks by identifying resources. 

###  Server-side 
Server-side service discovery allows client applications to find services through a router or a load balancer 

|Advantages|Disadvantages|
|---|---|
|Does not involve the client in exploring the details of finding an available service instances|Needs to be set up and managed by you unless already provided by the deployment environment|
|Creates an abstract between the client and server-side|Need to implement the load balancing mechanism for the central server |
|Removes the need to implement the discovery logic separately for each language and framework that the service clients use |Does not let the client choose a suitable service instance|
|Available for free, with some deployment environments ||
|Client needs to make only one call to request services, without having to be involved in looking up available instances ||

### Client-side
Client-side service discovery allows client applications to find services by looking through or querying a service registry, in which services instances and endpoints are all within the service registry. 

|Advantages|Disadvantages|
|---|---|
|Client can make intelligent decisions according to the requirements <br><br> Load-balancing decisions can be application specific. (e.g. using hashing)|Couples the client with the service registry, which means that the cient-side discovery logic has to be implemented for each programming language and framework used by the service clients |
|Less complicated and can be handled easily <br><br>Does not have to route the client application request through a router or load balancer| Makes application management complicated as microservices and architecture works with diverse technologies, frameworks and tools of different languages |

### Components 
|Component|Description|
|---|---|
|Service Provider|Registers itself with the service registry when it enters the system, and de-registers itself when it leaves the system|
|Service Consumer|Gets the location of a provided from the service registry, and then connects it to the service provider|
|Service registry|Database that contains the network locations of services instances. Service registry needs to be highly available and up to date, so clients can go through network locations obtained from the service registry. Consists of a cluster of servers that use a replication protocol to maintain consistency. |

### Implementation Approach
|Approach|Description|
|---|---|
|DNS-Based Approach|Use standard DNS libraries as clients. Each microservice has an entry in a DNS* zone file. It then does a DNS lookup in order to locate an instance. Or, configure a microservice to use a proxy (e.g. NGINX) that can periodically poll the DNS for service discovery. <br> Works with any programming language, works with no or minimal changes in the code.<br><br> However, cannot get real-time view with DNS; it gets insufficient support if different clients have different caching semantics. <br>Can be expensive options as it requires an operational overhead for managing zone files as new services keep getting added or removed. |
|Key/Value Store && Sidecar Approach|Consistent data store such as Consul or Zookeeper is used as the central service discovery mechanism. Uses key/values store and a sidecar to communicate. Microservice communicates with the local proxy, and another process communicates with the service discovery. The information is used to configure the proxy and fetch results. |
|Specialised Service Discovery using Library/Sidecar||

# Load Balancing
Load balancing refers to efficiently distributing incoming network traffic across a group of backend servers (server farm/server pool). Load balancer maximises speed and capacity utilisation, ensures that no one server is overworked, and redirects traffic when a server does down or a new server is added to the server group. 

Functions of load balancer: 
- Distributes client requests or network load efficiently across multiple servers
- Ensures high availability and reliability by sending requests only to servers that are online
- Provides the flexibility to add or subtract server as demand dictates

## Algorithms 
|Algorithm|Description|
|---|---|
|Round Robin|Requests are distributed across the group of servers in rotation. Does not take into consideration the characteristics of the application servers|
|Weighted Round Robin| Round robin that takes into account application server characteristics. Weights are assigned to each application server based on their traffic handling capacity, and requests are distributed sequentially based on that. |
|Least Connections |A new request is sent to the server with the fewest current connections to the client, taking the active connection load into account. Weighted Least Connection takes the computing capacity of each server into account.|
|Least Time|Sends requests to the server selected by a formula that combines the fastest response time and fewest active connections |
|Resource Based (Adaptive)|An agent installed on the application server reports its current load to the load balancer, and monitors the servers' availability status and resources. Load balancer queries the output from the agent to make decisions.|
|Fixed Weighting| Application server with the highest assigned weight will received all of the traffic. If the highest weight fails, all traffic will be directed to the next highest weighted application server.|
|Weighted Response Time|Response times of the application server determines which application receives the next request. |
|Source IP Hash|Source and destination IP addresses of the client are combined to generate a unique hash key, which is used to allocate the client to a particular server. The key can be regenerated if the session is broken. Useful if it is important that a client connect to a session that is still active after disconnecting. |
|URL Hash|Distribute writes evenly across multiple sites and send all reads to the site owning the object|



# Glossary
|Term|Description|
|---|---|
|DNS|Domain Name System. DNS translates domain names to IP addresses so browsers can load Internet resources |
|Sidecar|Sidecars are helper containers that provide extra services like github sync or data processing to the main container in the pod. A pod can have one or more containers, but one container should only do one thing. |
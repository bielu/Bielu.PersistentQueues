---
"bielu-persistentqueues": minor
---

Cluster: primaries now periodically remove the replica copies of messages their consumers finished with. This limits how far replica partitions grow and how much a failover redelivers, but it is a periodic cleanup and not a guarantee: with trimming disabled replicas still keep every message, and a failover before the next trim still redelivers the messages consumed since the last one. Messages waiting in `ReceiveLater`, dead-lettered messages, and messages the primary never received keep their replica copy. Configure it with `ClusterConfiguration.ReplicaTrimInterval` and `ReplicaTrimGracePeriod`. `IReplicationProtocol` gains `TrimReplicaAsync`.

---
"bielu-persistentqueues": minor
---

Cluster: fix ownership changes and define writes without a replica. A primary now copies its partition to every new replica. Before, a replica could stay empty when both owners changed, and miss messages written while it was considered dead. Open partition receives now stop when the partition moves to another node; previously the former primary kept delivering. Subscribe again after a stream ends. By default synchronous writes still succeed with a single copy when no replica is left, and a warning is now logged. Set `ClusterConfiguration.RequireReplicaForWrites` to reject them before anything is stored.

using Bielu.PersistentQueues.Partitioning;

namespace Bielu.PersistentQueues.Cluster;

/// <summary>
/// Recognizes the partition sub-queues the cluster manages.
/// </summary>
internal static class PartitionQueueName
{
    /// <summary>
    /// Checks for the exact name partitioning generates. A regular queue can have a name that only
    /// parses like one (for example <c>orders:partition-07</c>), and must not be reachable for peers.
    /// </summary>
    public static bool IsValid(string queueName) =>
        PartitionConstants.TryParsePartitionQueueName(queueName, out var baseName, out var partition) &&
        partition >= 0 &&
        PartitionConstants.FormatPartitionQueueName(baseName, partition) == queueName;
}

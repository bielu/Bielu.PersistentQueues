using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using Bielu.PersistentQueues.Partitioning;

namespace Bielu.PersistentQueues.Cluster;

/// <summary>
/// Remembers which messages this node consumed from partitions it owns, until their replica
/// copies have been trimmed.
/// </summary>
/// <remarks>
/// The log is the only evidence used to delete replica copies: a message that is merely absent
/// from the primary may never have arrived there, or may be waiting for a delayed retry.
/// It is kept in memory and bounded, because losing an entry is safe. The replica then keeps a
/// copy it no longer needs, which is redelivered at worst.
/// </remarks>
internal sealed class ConsumedMessageLog(int capacityPerPartition = ConsumedMessageLog.DefaultCapacityPerPartition)
{
    internal const int DefaultCapacityPerPartition = 250_000;

    private readonly ConcurrentDictionary<string, PartitionLog> _partitions = new(StringComparer.Ordinal);

    /// <summary>Records a consumed message.</summary>
    /// <returns><c>false</c> if the partition was full and its oldest entry was dropped to make room.</returns>
    public bool Record(string partitionQueueName, MessageId messageId) =>
        _partitions.GetOrAdd(partitionQueueName, _ => new PartitionLog()).Record(messageId, capacityPerPartition);

    /// <summary>Removes entries, because their copies were trimmed or the messages are live again.</summary>
    public void Forget(string partitionQueueName, IEnumerable<MessageId> messageIds)
    {
        if (_partitions.TryGetValue(partitionQueueName, out var partition))
            partition.Forget(messageIds);
    }

    /// <summary>Removes every entry of a partition.</summary>
    public void Clear(string partitionQueueName) => _partitions.TryRemove(partitionQueueName, out _);

    /// <summary>Removes the entries of every partition of a queue.</summary>
    public void ClearQueue(string queueName)
    {
        foreach (var partitionQueueName in _partitions.Keys)
        {
            if (PartitionConstants.TryParsePartitionQueueName(partitionQueueName, out var baseName, out _) && baseName == queueName)
                Clear(partitionQueueName);
        }
    }

    /// <summary>Returns the oldest entries that were consumed at least <paramref name="minimumAge"/> ago.</summary>
    public IReadOnlyList<MessageId> GetOldest(string partitionQueueName, TimeSpan minimumAge, int maxCount) =>
        _partitions.TryGetValue(partitionQueueName, out var partition) ? partition.GetOldest(minimumAge, maxCount) : [];

    private sealed class PartitionLog
    {
        private readonly object _lock = new();
        private readonly Queue<(MessageId Id, long Sequence, long ConsumedAt)> _entries = new();
        // The sequence of the live entry per message; queue entries with another sequence are stale.
        private readonly Dictionary<Guid, long> _live = new();
        private long _nextSequence;

        public bool Record(MessageId messageId, int capacity)
        {
            lock (_lock)
            {
                var sequence = _nextSequence++;
                _live[messageId.MessageIdentifier] = sequence;
                _entries.Enqueue((messageId, sequence, Environment.TickCount64));
                RemoveStaleHead();

                if (_entries.Count <= capacity)
                    return true;

                // Stale entries behind the head must not push out live ones.
                if (_live.Count < _entries.Count)
                    RemoveStaleEntries();
                if (_entries.Count <= capacity)
                    return true;

                _live.Remove(_entries.Dequeue().Id.MessageIdentifier);
                return false;
            }
        }

        public void Forget(IEnumerable<MessageId> messageIds)
        {
            lock (_lock)
            {
                foreach (var messageId in messageIds)
                    _live.Remove(messageId.MessageIdentifier);
                RemoveStaleHead();
            }
        }

        public IReadOnlyList<MessageId> GetOldest(TimeSpan minimumAge, int maxCount)
        {
            var consumedBefore = Environment.TickCount64 - (long)minimumAge.TotalMilliseconds;
            var result = new List<MessageId>();
            lock (_lock)
            {
                foreach (var entry in _entries)
                {
                    if (result.Count == maxCount || entry.ConsumedAt > consumedBefore)
                        break;
                    if (IsLive(entry.Id, entry.Sequence))
                        result.Add(entry.Id);
                }
            }

            return result;
        }

        private void RemoveStaleHead()
        {
            while (_entries.TryPeek(out var head) && !IsLive(head.Id, head.Sequence))
                _entries.Dequeue();
        }

        private void RemoveStaleEntries()
        {
            for (var remaining = _entries.Count; remaining > 0; remaining--)
            {
                var entry = _entries.Dequeue();
                if (IsLive(entry.Id, entry.Sequence))
                    _entries.Enqueue(entry);
            }
        }

        private bool IsLive(MessageId messageId, long sequence) =>
            _live.TryGetValue(messageId.MessageIdentifier, out var current) && current == sequence;
    }
}

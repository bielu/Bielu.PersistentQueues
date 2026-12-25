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

    /// <summary>
    /// Announces that the consumption of a message is about to be committed. The entry only becomes
    /// visible to <see cref="GetOldest"/> with <see cref="Confirm"/>.
    /// </summary>
    public ConsumptionReservation Reserve(string partitionQueueName, MessageId messageId) =>
        new(partitionQueueName, messageId, _partitions.GetOrAdd(partitionQueueName, _ => new PartitionLog()).Reserve(messageId));

    /// <summary>
    /// Records the message as consumed, unless the reservation was superseded or forgotten in the
    /// meantime because the message is live again.
    /// </summary>
    /// <returns><c>false</c> if the partition was full and its oldest entry was dropped to make room.</returns>
    public bool Confirm(ConsumptionReservation reservation) =>
        !_partitions.TryGetValue(reservation.PartitionQueueName, out var partition) ||
        partition.Confirm(reservation, capacityPerPartition);

    /// <summary>Withdraws a reservation whose commit failed.</summary>
    public void Cancel(ConsumptionReservation reservation)
    {
        if (_partitions.TryGetValue(reservation.PartitionQueueName, out var partition))
            partition.Cancel(reservation);
    }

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
        // Confirmed entries, oldest first. Entries whose sequence is no longer current are stale.
        private readonly Queue<(MessageId Id, long Sequence, long ConsumedAt)> _entries = new();
        private readonly Dictionary<Guid, (long Sequence, bool Confirmed)> _current = new();
        private int _confirmedCount;
        private long _nextSequence;

        public long Reserve(MessageId messageId)
        {
            lock (_lock)
            {
                Remove(messageId);
                var sequence = _nextSequence++;
                _current[messageId.MessageIdentifier] = (sequence, false);
                return sequence;
            }
        }

        public bool Confirm(ConsumptionReservation reservation, int capacity)
        {
            lock (_lock)
            {
                if (!IsCurrent(reservation.MessageId, reservation.Sequence))
                    return true;

                _current[reservation.MessageId.MessageIdentifier] = (reservation.Sequence, true);
                _entries.Enqueue((reservation.MessageId, reservation.Sequence, Environment.TickCount64));
                _confirmedCount++;

                var hasRoom = _confirmedCount <= capacity;
                RemoveStaleHead();
                if (!hasRoom)
                {
                    Remove(_entries.Peek().Id);
                    RemoveStaleHead();
                }

                // At least half of the entries are stale here, so the scan costs a constant
                // amount per recorded message.
                if (_entries.Count > 2L * capacity)
                    RemoveStaleEntries();
                return hasRoom;
            }
        }

        public void Cancel(ConsumptionReservation reservation)
        {
            lock (_lock)
            {
                if (IsCurrent(reservation.MessageId, reservation.Sequence))
                    Remove(reservation.MessageId);
            }
        }

        public void Forget(IEnumerable<MessageId> messageIds)
        {
            lock (_lock)
            {
                foreach (var messageId in messageIds)
                    Remove(messageId);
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
                    if (IsCurrent(entry.Id, entry.Sequence))
                        result.Add(entry.Id);
                }
            }

            return result;
        }

        private void Remove(MessageId messageId)
        {
            if (_current.Remove(messageId.MessageIdentifier, out var removed) && removed.Confirmed)
                _confirmedCount--;
        }

        private void RemoveStaleHead()
        {
            while (_entries.TryPeek(out var head) && !IsCurrent(head.Id, head.Sequence))
                _entries.Dequeue();
        }

        private void RemoveStaleEntries()
        {
            for (var remaining = _entries.Count; remaining > 0; remaining--)
            {
                var entry = _entries.Dequeue();
                if (IsCurrent(entry.Id, entry.Sequence))
                    _entries.Enqueue(entry);
            }
        }

        private bool IsCurrent(MessageId messageId, long sequence) =>
            _current.TryGetValue(messageId.MessageIdentifier, out var current) && current.Sequence == sequence;
    }
}

/// <summary>
/// A message whose consumption is being committed; see <see cref="ConsumedMessageLog.Reserve"/>.
/// </summary>
internal readonly record struct ConsumptionReservation(string PartitionQueueName, MessageId MessageId, long Sequence);

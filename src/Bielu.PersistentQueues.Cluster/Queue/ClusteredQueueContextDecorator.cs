using System;
using System.Collections.Generic;
using System.Linq;

namespace Bielu.PersistentQueues.Cluster;

/// <summary>
/// Receives the outcome of messages committed through a <see cref="ClusteredQueueContextDecorator"/>.
/// </summary>
internal interface IConsumptionObserver
{
    /// <summary>Called right before the outcome of messages is committed.</summary>
    /// <param name="consumed">Messages that were processed or moved to another queue.</param>
    /// <param name="retained">Messages that were delayed or dead-lettered, and can therefore return.</param>
    /// <returns>The reservations to settle once the commit completed or failed.</returns>
    IReadOnlyList<ConsumptionReservation> OnCommitting(IReadOnlyList<Message> consumed, IReadOnlyList<Message> retained);

    /// <summary>Called when that commit succeeded. Only now may replica copies be trimmed.</summary>
    void OnCommitted(IReadOnlyList<ConsumptionReservation> reservations);

    /// <summary>Called when that commit failed.</summary>
    void OnCommitFailed(IReadOnlyList<ConsumptionReservation> reservations);
}

/// <summary>
/// Reports which messages a consumer really finished with, so only their replica copies are trimmed.
/// </summary>
internal class ClusteredQueueContextDecorator(IQueueContext inner, IReadOnlyList<Message> messages, IConsumptionObserver observer)
    : IQueueContext
{
    private readonly HashSet<Guid> _handled = [];
    private readonly List<Message> _consumed = [];
    private readonly List<Message> _retained = [];

    /// <inheritdoc />
    public void CommitChanges()
    {
        // Announced before the commit: once it completes, another consumer can bring a message back
        // and delay it. That discards the reservation, so the late confirmation has no effect.
        var reservations = _consumed.Count > 0 || _retained.Count > 0
            ? observer.OnCommitting(_consumed, _retained)
            : [];

        try
        {
            inner.CommitChanges();
        }
        catch
        {
            observer.OnCommitFailed(reservations);
            throw;
        }

        observer.OnCommitted(reservations);
        _consumed.Clear();
        _retained.Clear();
    }

    /// <inheritdoc />
    public void SuccessfullyReceived()
    {
        inner.SuccessfullyReceived();
        Track(messages, _consumed);
    }

    /// <inheritdoc />
    public void MoveTo(string queueName)
    {
        inner.MoveTo(queueName);
        TrackMoved(messages);
    }

    /// <inheritdoc cref="IQueueContext.MoveToDeadLetter" />
    public void MoveToDeadLetter()
    {
        inner.MoveToDeadLetter();
        Track(messages, _retained);
    }

    /// <inheritdoc />
    public void ReceiveLater(TimeSpan timeSpan)
    {
        inner.ReceiveLater(timeSpan);
        Track(messages, _retained);
    }

    /// <inheritdoc />
    public void ReceiveLater(DateTimeOffset time)
    {
        inner.ReceiveLater(time);
        Track(messages, _retained);
    }

    /// <inheritdoc />
    public void Send(Message message) => inner.Send(message);

    /// <inheritdoc />
    public void Send<T>(T content, string? destinationUri = null, string? queueName = null,
        Dictionary<string, string>? headers = null, DateTime? deliverBy = null, int? maxAttempts = null,
        string? partitionKey = null) =>
        inner.Send(content, destinationUri, queueName, headers, deliverBy, maxAttempts, partitionKey);

    /// <inheritdoc />
    public void Enqueue(Message message) => inner.Enqueue(message);

    /// <inheritdoc />
    public void Enqueue<T>(T content, string? queueName = null, Dictionary<string, string>? headers = null,
        string? partitionKey = null) =>
        inner.Enqueue(content, queueName, headers, partitionKey);

    protected void TrackConsumed(IEnumerable<Message> handled) => Track(handled, _consumed);

    protected void TrackRetained(IEnumerable<Message> handled) => Track(handled, _retained);

    // Moving a message out of the dead letter queue by hand can put it back into its partition.
    protected void TrackMoved(IEnumerable<Message> handled)
    {
        foreach (var message in handled)
            Track([message], DeadLetterConstants.IsDeadLetterQueue(message.QueueString ?? string.Empty) ? _retained : _consumed);
    }

    // Whole-batch operations only apply to messages without an earlier outcome, as in the inner context.
    private void Track(IEnumerable<Message> handled, List<Message> outcome) =>
        outcome.AddRange(handled.Where(m => _handled.Add(m.Id.MessageIdentifier)));
}

/// <summary>
/// The <see cref="IBatchQueueContext"/> counterpart of <see cref="ClusteredQueueContextDecorator"/>.
/// </summary>
internal sealed class ClusteredBatchQueueContextDecorator(IBatchQueueContext inner, IConsumptionObserver observer)
    : ClusteredQueueContextDecorator(inner, inner.Messages, observer), IBatchQueueContext
{
    private readonly IBatchQueueContext _inner = inner;

    /// <inheritdoc />
    public Message[] Messages => _inner.Messages;

    /// <inheritdoc />
    public void SuccessfullyReceived(Message[] messages)
    {
        _inner.SuccessfullyReceived(messages);
        TrackConsumed(messages);
    }

    /// <inheritdoc />
    public void SuccessfullyReceived(Guid[] messageIds)
    {
        _inner.SuccessfullyReceived(messageIds);
        TrackConsumed(Find(messageIds));
    }

    /// <inheritdoc />
    public void MoveTo(string queueName, Message[] messages)
    {
        _inner.MoveTo(queueName, messages);
        TrackMoved(messages);
    }

    /// <inheritdoc />
    public void MoveToDeadLetter(Message[] messages)
    {
        _inner.MoveToDeadLetter(messages);
        TrackRetained(messages);
    }

    /// <inheritdoc />
    public void MoveToDeadLetter(Guid[] messageIds)
    {
        _inner.MoveToDeadLetter(messageIds);
        TrackRetained(Find(messageIds));
    }

    /// <inheritdoc />
    public void ReceiveLater(Message[] messages, TimeSpan timeSpan)
    {
        _inner.ReceiveLater(messages, timeSpan);
        TrackRetained(messages);
    }

    /// <inheritdoc />
    public void ReceiveLater(Guid[] messageIds, TimeSpan timeSpan)
    {
        _inner.ReceiveLater(messageIds, timeSpan);
        TrackRetained(Find(messageIds));
    }

    /// <inheritdoc />
    public void ReceiveLater(Message[] messages, DateTimeOffset time)
    {
        _inner.ReceiveLater(messages, time);
        TrackRetained(messages);
    }

    /// <inheritdoc />
    public void ReceiveLater(Guid[] messageIds, DateTimeOffset time)
    {
        _inner.ReceiveLater(messageIds, time);
        TrackRetained(Find(messageIds));
    }

    private IEnumerable<Message> Find(Guid[] messageIds) =>
        Messages.Where(m => messageIds.Contains(m.Id.MessageIdentifier));
}

/// <summary>
/// Pairs a received message with its <see cref="ClusteredQueueContextDecorator"/>.
/// </summary>
internal sealed class ClusteredMessageContextDecorator(IMessageContext inner, IConsumptionObserver observer) : IMessageContext
{
    /// <inheritdoc />
    public Message Message => inner.Message;

    /// <inheritdoc />
    public IQueueContext QueueContext { get; } =
        new ClusteredQueueContextDecorator(inner.QueueContext, [inner.Message], observer);
}

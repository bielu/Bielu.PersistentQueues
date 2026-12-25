using System;
using System.Collections.Generic;
using System.Linq;
using Bielu.PersistentQueues.Cluster;
using Shouldly;
using Xunit;

namespace Bielu.PersistentQueues.Tests;

public class ClusteredQueueContextDecoratorTests
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void commit_changes_confirms_consumption_only_after_the_commit_succeeded(bool fail)
    {
        var message = Message.Create(data: new byte[] { 1 }, queue: "orders:partition-0");
        var log = new ConsumedMessageLog();
        MessageId[] Trimmable() => [.. log.GetOldest("orders:partition-0", TimeSpan.Zero, 10)];
        var inner = new FakeQueueContext(() =>
        {
            // What a trim cycle would see while the commit is still running
            Trimmable().ShouldBeEmpty();
            if (fail)
                throw new InvalidOperationException("commit failed");
        });
        var context = new ClusteredQueueContextDecorator(inner, [message], new LogObserver(log));
        context.SuccessfullyReceived();

        if (fail)
            Should.Throw<InvalidOperationException>(context.CommitChanges);
        else
            context.CommitChanges();

        Trimmable().ShouldBe(fail ? [] : [message.Id]);
    }

    private sealed class LogObserver(ConsumedMessageLog log) : IConsumptionObserver
    {
        public IReadOnlyList<ConsumptionReservation> OnCommitting(IReadOnlyList<Message> consumed, IReadOnlyList<Message> retained) =>
            [.. consumed.Select(m => log.Reserve(m.QueueString!, m.Id))];

        public void OnCommitted(IReadOnlyList<ConsumptionReservation> reservations)
        {
            foreach (var reservation in reservations)
                log.Confirm(reservation);
        }

        public void OnCommitFailed(IReadOnlyList<ConsumptionReservation> reservations)
        {
            foreach (var reservation in reservations)
                log.Cancel(reservation);
        }
    }

    private sealed class FakeQueueContext(Action commit) : IQueueContext
    {
        public void CommitChanges() => commit();
        public void SuccessfullyReceived() { }
        public void MoveTo(string queueName) { }
        public void MoveToDeadLetter() { }
        public void ReceiveLater(TimeSpan timeSpan) { }
        public void ReceiveLater(DateTimeOffset time) { }
        public void Send(Message message) { }
        public void Enqueue(Message message) { }

        public void Send<T>(T content, string? destinationUri = null, string? queueName = null,
            Dictionary<string, string>? headers = null, DateTime? deliverBy = null, int? maxAttempts = null,
            string? partitionKey = null)
        { }

        public void Enqueue<T>(T content, string? queueName = null, Dictionary<string, string>? headers = null,
            string? partitionKey = null)
        { }
    }
}

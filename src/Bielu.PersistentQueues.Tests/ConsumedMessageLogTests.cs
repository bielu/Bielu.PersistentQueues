using System;
using System.Linq;
using Bielu.PersistentQueues.Cluster;
using Shouldly;
using Xunit;

namespace Bielu.PersistentQueues.Tests;

public class ConsumedMessageLogTests
{
    private const string Partition = "orders:partition-0";

    [Fact]
    public void get_oldest_returns_entries_in_order_up_to_the_limit()
    {
        var log = new ConsumedMessageLog();
        var ids = Record(log, Partition, 3);

        log.GetOldest(Partition, TimeSpan.Zero, 2).ShouldBe(ids.Take(2));
        log.GetOldest("orders:partition-1", TimeSpan.Zero, 2).ShouldBeEmpty();
    }

    [Fact]
    public void get_oldest_skips_entries_younger_than_the_minimum_age()
    {
        var log = new ConsumedMessageLog();
        Record(log, Partition, 1);

        log.GetOldest(Partition, TimeSpan.FromMinutes(1), 10).ShouldBeEmpty();
    }

    [Fact]
    public void record_drops_the_oldest_entry_when_the_partition_is_full()
    {
        var log = new ConsumedMessageLog(capacityPerPartition: 2);
        var ids = Record(log, Partition, 2);
        var newest = MessageId.GenerateRandom();

        log.Record(Partition, newest).ShouldBeFalse();

        log.GetOldest(Partition, TimeSpan.Zero, 10).ShouldBe([ids[1], newest]);
    }

    [Fact]
    public void record_does_not_drop_live_entries_when_a_message_is_recorded_twice()
    {
        var log = new ConsumedMessageLog(capacityPerPartition: 2);
        var ids = Record(log, Partition, 2);

        log.Record(Partition, ids[1]).ShouldBeTrue();

        log.GetOldest(Partition, TimeSpan.Zero, 10).ShouldBe(ids);
    }

    [Fact]
    public void forget_removes_entries_until_they_are_recorded_again()
    {
        var log = new ConsumedMessageLog();
        var ids = Record(log, Partition, 3);

        log.Forget(Partition, [ids[1]]);
        log.GetOldest(Partition, TimeSpan.Zero, 10).ShouldBe([ids[0], ids[2]]);

        log.Record(Partition, ids[1]);
        log.GetOldest(Partition, TimeSpan.Zero, 10).ShouldBe([ids[0], ids[2], ids[1]]);
    }

    [Fact]
    public void clear_queue_removes_only_the_partitions_of_that_queue()
    {
        var log = new ConsumedMessageLog();
        Record(log, Partition, 1);
        var other = Record(log, "payments:partition-0", 1);

        log.ClearQueue("orders");

        log.GetOldest(Partition, TimeSpan.Zero, 10).ShouldBeEmpty();
        log.GetOldest("payments:partition-0", TimeSpan.Zero, 10).ShouldBe(other);
    }

    private static MessageId[] Record(ConsumedMessageLog log, string partition, int count)
    {
        var ids = Enumerable.Range(0, count).Select(_ => MessageId.GenerateRandom()).ToArray();
        foreach (var id in ids)
            log.Record(partition, id).ShouldBeTrue();
        return ids;
    }
}

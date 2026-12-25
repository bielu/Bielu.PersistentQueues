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

        Record(log, Partition, newest).ShouldBeFalse();

        log.GetOldest(Partition, TimeSpan.Zero, 10).ShouldBe([ids[1], newest]);
    }

    [Fact]
    public void record_does_not_drop_live_entries_when_a_message_is_recorded_twice()
    {
        var log = new ConsumedMessageLog(capacityPerPartition: 2);
        var ids = Record(log, Partition, 2);

        Record(log, Partition, ids[1]).ShouldBeTrue();

        log.GetOldest(Partition, TimeSpan.Zero, 10).ShouldBe(ids);
    }

    [Fact]
    public void forget_removes_entries_until_they_are_recorded_again()
    {
        var log = new ConsumedMessageLog();
        var ids = Record(log, Partition, 3);

        log.Forget(Partition, [ids[1]]);
        log.GetOldest(Partition, TimeSpan.Zero, 10).ShouldBe([ids[0], ids[2]]);

        Record(log, Partition, ids[1]);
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

    [Fact]
    public void reservation_is_invisible_until_it_is_confirmed()
    {
        var log = new ConsumedMessageLog();
        var id = MessageId.GenerateRandom();

        var reservation = log.Reserve(Partition, id);
        log.GetOldest(Partition, TimeSpan.Zero, 10).ShouldBeEmpty();

        log.Confirm(reservation).ShouldBeTrue();
        log.GetOldest(Partition, TimeSpan.Zero, 10).ShouldBe([id]);
    }

    [Theory]
    [InlineData("cancel")]
    [InlineData("forget")]
    [InlineData("supersede")]
    public void confirm_has_no_effect_after_the_reservation_was_discarded(string discard)
    {
        var log = new ConsumedMessageLog();
        var id = MessageId.GenerateRandom();
        var reservation = log.Reserve(Partition, id);

        if (discard == "cancel")
            log.Cancel(reservation);
        else if (discard == "forget")
            log.Forget(Partition, [id]);
        else
            log.Reserve(Partition, id);
        log.Confirm(reservation).ShouldBeTrue();

        log.GetOldest(Partition, TimeSpan.Zero, 10).ShouldBeEmpty();
    }

    [Fact]
    public void repeated_entries_neither_evict_others_nor_break_the_order()
    {
        var log = new ConsumedMessageLog(capacityPerPartition: 3);
        var ids = Record(log, Partition, 3);

        for (var i = 0; i < 100; i++)
            Record(log, Partition, ids[1 + i % 2]).ShouldBeTrue();

        log.GetOldest(Partition, TimeSpan.Zero, 10).ShouldBe([ids[0], ids[1], ids[2]]);
    }

    private static bool Record(ConsumedMessageLog log, string partition, MessageId id) =>
        log.Confirm(log.Reserve(partition, id));

    private static MessageId[] Record(ConsumedMessageLog log, string partition, int count)
    {
        var ids = Enumerable.Range(0, count).Select(_ => MessageId.GenerateRandom()).ToArray();
        foreach (var id in ids)
            Record(log, partition, id).ShouldBeTrue();
        return ids;
    }
}

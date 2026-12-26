using System;
using System.Linq;
using System.Net;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;
using Bielu.PersistentQueues.Cluster;
using Bielu.PersistentQueues.Logging;
using Bielu.PersistentQueues.Partitioning;
using Bielu.PersistentQueues.Serialization;
using Bielu.PersistentQueues.Storage.LMDB;
using LightningDB;
using Microsoft.Extensions.Logging;
using Shouldly;
using Xunit;
using Xunit.Abstractions;

namespace Bielu.PersistentQueues.Tests;

/// <summary>
/// Runs real nodes (LMDB store, gossip and replication over loopback TCP) against each other.
/// </summary>
public class ClusterEndToEndTests(ITestOutputHelper output) : TestBase(output)
{
    private const string QueueName = "orders";

    // Partitions are assigned over nodes ordered by ID, so the IDs fix who owns what:
    // with both nodes active the low node owns partition 0 and the high node partition 1.
    private static readonly Guid LowNodeId = new("00000000-0000-0000-0000-000000000001");
    private static readonly Guid HighNodeId = new("00000000-0000-0000-0000-000000000002");

    private const int PartitionCount = 2;

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task start_cluster_joining_node_receives_messages_stored_before_it_joined(bool joinerHasLowId)
    {
        await using var existing = StartNode(joinerHasLowId ? HighNodeId : LowNodeId);
        var messages = Enumerable.Range(0, PartitionCount).Select(_ => NewMessage(QueueName)).ToArray();
        for (var partition = 0; partition < PartitionCount; partition++)
            existing.Queue.EnqueueToPartition(messages[partition], partition);

        await using var joiner = StartNode(joinerHasLowId ? LowNodeId : HighNodeId, existing.GossipEndpoint);

        // The joiner takes over one partition as primary and becomes the replica of the other one.
        await WaitUntilAsync(() => joiner.OwnedCount == 1 && existing.OwnedCount == 1);
        for (var partition = 0; partition < PartitionCount; partition++)
        {
            var (p, id) = (partition, messages[partition].Id);
            await WaitUntilAsync(() => joiner.Holds(p, id));
        }
    }

    [Fact]
    public async Task start_cluster_joining_established_cluster_pulls_from_the_previous_primary()
    {
        // Without replicas only the previous primary holds the message. Partition 5 of 6 belongs
        // to the second of two nodes and moves to the third one when it joins.
        const int partitionCount = 6;
        const int partition = 5;
        var thirdNodeId = new Guid("00000000-0000-0000-0000-000000000003");
        await using var first = StartNode(LowNodeId, partitionCount, replicationFactor: 1);
        await using var second = StartNode(HighNodeId, partitionCount, replicationFactor: 1, first.GossipEndpoint);
        await WaitUntilAsync(() => first.OwnedCount == 3 && second.OwnedCount == 3);
        var message = NewMessage(QueueName);
        second.Queue.EnqueueToPartition(message, partition);
        second.Holds(partition, message.Id).ShouldBeTrue();

        await using var third = StartNode(thirdNodeId, partitionCount, replicationFactor: 1, first.GossipEndpoint);

        await WaitUntilAsync(() => third.OwnedCount == 2 && third.Holds(partition, message.Id));
    }

    [Fact]
    public async Task replica_trim_removes_consumed_copies_and_keeps_writes_the_primary_never_received()
    {
        await using var primary = StartNode(LowNodeId);
        await using var replica = StartNode(HighNodeId, primary.GossipEndpoint);
        await WaitUntilAsync(() => primary.OwnedCount == 1 && replica.OwnedCount == 1);
        const int partition = 0;
        var consumed = NewMessage(QueueName);
        primary.Queue.EnqueueToPartition(consumed, partition);
        await WaitUntilAsync(() => replica.Holds(partition, consumed.Id));

        // A write that reached the replica node but never the primary, as after a network split
        var stranded = NewMessage(PartitionConstants.FormatPartitionQueueName(QueueName, partition));
        replica.Queue.Store.StoreIncoming(stranded);

        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        await foreach (var context in primary.Queue.ReceiveFromPartition(QueueName, partition, cancellationToken: timeout.Token))
        {
            context.Message.Id.ShouldBe(consumed.Id);
            context.QueueContext.SuccessfullyReceived();
            context.QueueContext.CommitChanges();
            break;
        }

        await WaitUntilAsync(() => !replica.Holds(partition, consumed.Id));
        await DeterministicDelayAsync(500, timeout.Token);
        replica.Holds(partition, stranded.Id).ShouldBeTrue("the only copy of the message was deleted");
    }

    [Fact]
    public async Task handoff_to_two_new_owners_gives_the_replica_what_the_primary_recovered_later()
    {
        // Partition 3 of 4 belongs to nodes 4 and 1. When node 1 leaves it moves to nodes 2 and 3,
        // and node 2 is held back until node 3 has read the still empty partition from it.
        const int partitionCount = 4;
        const int partition = 3;
        var partitionQueueName = PartitionConstants.FormatPartitionQueueName(QueueName, partition);
        var armed = false;
        var replicaRead = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Task BeforePrimarySyncAsync(string queueName) =>
            Volatile.Read(ref armed) && queueName == partitionQueueName ? replicaRead.Task.WaitAsync(TimeSpan.FromSeconds(10)) : Task.CompletedTask;
        void AfterReplicaSync(string queueName, int count)
        {
            if (!Volatile.Read(ref armed) || queueName != partitionQueueName)
                return;
            count.ShouldBe(0);
            replicaRead.TrySetResult();
        }

        static Guid Id(int i) => new($"00000000-0000-0000-0000-00000000000{i}");
        var leaving = StartNode(Id(1), partitionCount, replicationFactor: 2);
        var leavingDisposed = false;
        try
        {
            await using var newPrimary = StartNode(Id(2), partitionCount, 2,
                inner => new HookedReplicationProtocolDecorator(inner) { BeforeSync = BeforePrimarySyncAsync }, leaving.GossipEndpoint);
            await using var newReplica = StartNode(Id(3), partitionCount, 2,
                inner => new HookedReplicationProtocolDecorator(inner) { AfterSync = AfterReplicaSync }, leaving.GossipEndpoint);
            await using var source = StartNode(Id(4), partitionCount, 2, wrap: null, leaving.GossipEndpoint);
            await WaitUntilAsync(() => new[] { leaving, newPrimary, newReplica, source }.All(n =>
                n.Assignment.GetPrimaryPartitions(Id(4)).Count == 1 && n.OwnedCount == 1));
            var message = NewMessage(QueueName);
            source.Queue.EnqueueToPartition(message, partition);
            newPrimary.Holds(partition, message.Id).ShouldBeFalse();
            newReplica.Holds(partition, message.Id).ShouldBeFalse();

            Volatile.Write(ref armed, true);
            leavingDisposed = true;
            await leaving.DisposeAsync();

            await WaitUntilAsync(() => newPrimary.Holds(partition, message.Id));
            replicaRead.Task.IsCompletedSuccessfully.ShouldBeTrue();
            await WaitUntilAsync(() => newReplica.Holds(partition, message.Id));
        }
        finally
        {
            if (!leavingDisposed)
                await leaving.DisposeAsync();
        }
    }

    private static async Task WaitUntilAsync(Func<bool> condition)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        while (!condition())
        {
            timeout.IsCancellationRequested.ShouldBeFalse("the cluster did not reach the expected state in time");
            await DeterministicDelayAsync(50, CancellationToken.None);
        }
    }

    private Node StartNode(Guid nodeId, params IPEndPoint[] seeds) =>
        StartNode(nodeId, PartitionCount, replicationFactor: 2, seeds);

    private Node StartNode(Guid nodeId, int partitionCount, int replicationFactor, params IPEndPoint[] seeds) =>
        StartNode(nodeId, partitionCount, replicationFactor, wrap: null, seeds);

    private Node StartNode(Guid nodeId, int partitionCount, int replicationFactor,
        Func<IReplicationProtocol, IReplicationProtocol>? wrap, params IPEndPoint[] seeds)
    {
        var config = new ClusterConfiguration
        {
            NodeId = nodeId,
            SharedSecret = "end-to-end-test-secret",
            ReplicationFactor = replicationFactor,
            HeartbeatInterval = TimeSpan.FromMilliseconds(200),
            ReplicaTrimInterval = TimeSpan.FromMilliseconds(100),
            ReplicaTrimGracePeriod = TimeSpan.FromMilliseconds(100)
        };
        config.SeedNodes.AddRange(seeds);

        var environment = LightningEnvironment();
        var endpoint = new IPEndPoint(IPAddress.Loopback, GetFreePortBlock());
        var queue = new QueueConfiguration()
            .WithDefaultsForTest(Output)
            .ReceiveMessagesAt(endpoint)
            .SerializeWith(new MessageSerializer())
            .StoreWithLmdb(() => environment)
            .BuildAndStartQueue();
        var partitioned = new PartitionedQueue(queue, new HashPartitionStrategy());
        partitioned.CreatePartitionedQueue(QueueName, partitionCount);

        var coordinator = new GossipClusterCoordinator(config, endpoint,
            new RecordingLogger<GossipClusterCoordinator>(OutputWriter, LogLevel.Information));
        var assignment = new PartitionAssignmentTable(
            new RecordingLogger<PartitionAssignmentTable>(OutputWriter, LogLevel.Information), replicationFactor);
        IReplicationProtocol replication = new TcpReplicationProtocol(queue.Store,
            new IPEndPoint(endpoint.Address, endpoint.Port + config.GossipPortOffset + 1), config, assignment,
            new RecordingLogger<TcpReplicationProtocol>(OutputWriter, LogLevel.Information));
        replication = wrap?.Invoke(replication) ?? replication;
        var clustered = new ClusteredPartitionedQueueDecorator(partitioned, coordinator, assignment, replication, config,
            new RecordingLogger<ClusteredPartitionedQueueDecorator>(OutputWriter, LogLevel.Information));
        clustered.StartCluster();
        return new Node(clustered, assignment, nodeId, coordinator.LocalNode.GossipEndpoint, environment);
    }

    /// <summary>
    /// Finds a port whose two successors (gossip and replication) are free as well. The ports are
    /// below the ephemeral range, so an outgoing connection cannot take them before the node binds.
    /// </summary>
    private static int GetFreePortBlock()
    {
        while (true)
        {
            var port = Random.Shared.Next(20000, 30000);
            try
            {
                for (var offset = 0; offset < 3; offset++)
                {
                    using var listener = new TcpListener(IPAddress.Loopback, port + offset);
                    listener.Start();
                }

                return port;
            }
            catch (SocketException)
            {
                // Taken by another process; try another block.
            }
        }
    }

    /// <summary>Lets a test order the partition copies of different nodes.</summary>
    private sealed class HookedReplicationProtocolDecorator(IReplicationProtocol inner) : IReplicationProtocol
    {
        public Func<string, Task>? BeforeSync { get; init; }
        public Action<string, int>? AfterSync { get; init; }

        public async Task<IReadOnlyList<Message>> SyncPartitionAsync(IPEndPoint sourceEndpoint, string queueName,
            MessageId? afterMessageId, CancellationToken cancellationToken = default)
        {
            if (BeforeSync != null)
                await BeforeSync(queueName);
            var page = await inner.SyncPartitionAsync(sourceEndpoint, queueName, afterMessageId, cancellationToken);
            AfterSync?.Invoke(queueName, page.Count);
            return page;
        }

        public Task<bool> ReplicateAsync(IPEndPoint replicaEndpoint, string queueName, IReadOnlyList<Message> messages, long epoch,
            CancellationToken cancellationToken = default) =>
            inner.ReplicateAsync(replicaEndpoint, queueName, messages, epoch, cancellationToken);

        public Task<bool> TrimReplicaAsync(IPEndPoint replicaEndpoint, string queueName, IReadOnlyList<MessageId> messageIds,
            CancellationToken cancellationToken = default) =>
            inner.TrimReplicaAsync(replicaEndpoint, queueName, messageIds, cancellationToken);

        public Task StartListeningAsync(CancellationToken cancellationToken = default) => inner.StartListeningAsync(cancellationToken);
        public void Dispose() => inner.Dispose();
        public ValueTask DisposeAsync() => inner.DisposeAsync();
    }

    private sealed record Node(ClusteredPartitionedQueueDecorator Queue, IPartitionAssignment Assignment, Guid NodeId,
        IPEndPoint GossipEndpoint, LightningEnvironment Environment) : IAsyncDisposable
    {
        public int OwnedCount => Assignment.GetPrimaryPartitions(NodeId).Count;

        public bool Holds(int partition, MessageId id) =>
            Queue.Store.GetMessage(PartitionConstants.FormatPartitionQueueName(QueueName, partition), id) != null;

        public async ValueTask DisposeAsync()
        {
            await Queue.DisposeAsync();
            Environment.Dispose();
        }
    }
}

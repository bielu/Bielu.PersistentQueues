using System;
using System.Collections.Generic;
using System.Linq;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Bielu.PersistentQueues.Cluster;
using Bielu.PersistentQueues.Logging;
using Bielu.PersistentQueues.Partitioning;
using Bielu.PersistentQueues.Serialization;
using Bielu.PersistentQueues.Storage;
using Bielu.PersistentQueues.Storage.LMDB;
using Microsoft.Extensions.Logging;
using Shouldly;
using Xunit;
using Xunit.Abstractions;

namespace Bielu.PersistentQueues.Tests;

public class ClusteredPartitionedQueueDecoratorTests(ITestOutputHelper output) : TestBase(output)
{
    private const string QueueName = "orders";
    private const int PartitionCount = 4;

    [Fact]
    public async Task enqueue_on_primary_stores_locally_and_replicates_partition_message()
    {
        await ClusterScenarioAsync(ctx =>
        {
            var partition = ctx.PartitionsWhere(a => a.PrimaryNodeId == ctx.Local.NodeId).First();
            var partitionQueueName = PartitionConstants.FormatPartitionQueueName(QueueName, partition);
            var replica = ctx.NodeById(ctx.Assignment.GetAssignment(QueueName, partition)!.ReplicaNodeId);
            var message = NewMessage(QueueName, "payload");

            ctx.Clustered.EnqueueToPartition(message, partition);

            ctx.Queue.Store.PersistedIncoming(partitionQueueName)
                .Select(m => m.Id).ShouldContain(message.Id);

            var call = ctx.Replication.Calls.ShouldHaveSingleItem();
            call.QueueName.ShouldBe(partitionQueueName);
            call.Endpoint.Port.ShouldBe(replica.QueueEndpoint.Port + ctx.Config.GossipPortOffset + 1);
            var replicated = call.Messages.ShouldHaveSingleItem();
            replicated.Id.ShouldBe(message.Id);
            replicated.QueueString.ShouldBe(partitionQueueName);
        });
    }

    [Fact]
    public async Task enqueue_on_replica_forwards_to_primary_and_keeps_replica_copy()
    {
        await ClusterScenarioAsync(ctx =>
        {
            var partition = ctx.PartitionsWhere(a => a.ReplicaNodeId == ctx.Local.NodeId).First();
            var partitionQueueName = PartitionConstants.FormatPartitionQueueName(QueueName, partition);
            var primary = ctx.NodeById(ctx.Assignment.GetAssignment(QueueName, partition)!.PrimaryNodeId);
            var message = NewMessage(QueueName, "payload");

            ctx.Clustered.EnqueueToPartition(message, partition);

            var forwarded = ctx.Queue.Store.PersistedOutgoing().ShouldHaveSingleItem();
            forwarded.Id.ShouldBe(message.Id);
            forwarded.QueueString.ShouldBe(partitionQueueName);
            forwarded.Destination!.Port.ShouldBe(primary.QueueEndpoint.Port);

            ctx.Queue.Store.PersistedIncoming(partitionQueueName)
                .Select(m => m.Id).ShouldBe([message.Id]);
            ctx.Replication.Calls.ShouldBeEmpty();
        });
    }

    [Fact]
    public async Task enqueue_on_uninvolved_node_forwards_to_primary_and_replicates_to_replica()
    {
        await ClusterScenarioAsync(ctx =>
        {
            var partition = ctx.PartitionsWhere(a =>
                a.PrimaryNodeId != ctx.Local.NodeId && a.ReplicaNodeId != ctx.Local.NodeId).First();
            var partitionQueueName = PartitionConstants.FormatPartitionQueueName(QueueName, partition);
            var assignment = ctx.Assignment.GetAssignment(QueueName, partition)!;
            var message = NewMessage(QueueName, "payload");

            ctx.Clustered.EnqueueToPartition(message, partition);

            ctx.Queue.Store.PersistedIncoming(partitionQueueName).ShouldBeEmpty();
            ctx.Queue.Store.PersistedOutgoing().ShouldHaveSingleItem().Destination!.Port
                .ShouldBe(ctx.NodeById(assignment.PrimaryNodeId).QueueEndpoint.Port);

            var call = ctx.Replication.Calls.ShouldHaveSingleItem();
            call.Endpoint.Port.ShouldBe(ctx.NodeById(assignment.ReplicaNodeId).QueueEndpoint.Port + ctx.Config.GossipPortOffset + 1);
            call.Messages.ShouldHaveSingleItem().QueueString.ShouldBe(partitionQueueName);
        }, nodeCount: 3);
    }

    [Fact]
    public async Task enqueue_routes_through_cluster_using_partition_strategy()
    {
        await ClusterScenarioAsync(ctx =>
        {
            var owned = ctx.PartitionsWhere(a => a.PrimaryNodeId == ctx.Local.NodeId).ToHashSet();
            var messages = Enumerable.Range(0, 20)
                .Select(i => Message.Create(data: Encoding.UTF8.GetBytes("x"), queue: QueueName, partitionKey: $"key-{i}"))
                .ToList();

            foreach (var message in messages)
                ctx.Clustered.Enqueue(message);

            var expectedLocal = messages.Count(m => owned.Contains(ctx.Clustered.ResolvePartition(m)));
            ctx.Replication.Calls.Count.ShouldBe(expectedLocal);
            ctx.Queue.Store.PersistedOutgoing().Count().ShouldBe(messages.Count - expectedLocal);
        });
    }

    [Fact]
    public async Task synchronous_mode_throws_when_replica_does_not_acknowledge()
    {
        await ClusterScenarioAsync(ctx =>
        {
            ctx.Replication.Acknowledge = false;
            var partition = ctx.PartitionsWhere(a => a.PrimaryNodeId == ctx.Local.NodeId).First();
            var message = NewMessage(QueueName, "payload");

            var ex = Should.Throw<ClusterReplicationException>(() => ctx.Clustered.EnqueueToPartition(message, partition));

            ex.PartitionKey.ShouldBe(PartitionConstants.FormatPartitionQueueName(QueueName, partition));
            // The primary copy is kept, so the message is under-replicated rather than lost
            ctx.Queue.Store.PersistedIncoming(ex.PartitionKey).Select(m => m.Id).ShouldContain(message.Id);
        });
    }

    [Fact]
    public async Task synchronous_mode_throws_when_replica_is_not_active()
    {
        await ClusterScenarioAsync(ctx =>
        {
            var partition = ctx.PartitionsWhere(a => a.PrimaryNodeId == ctx.Local.NodeId).First();
            ctx.NodeById(ctx.Assignment.GetAssignment(QueueName, partition)!.ReplicaNodeId).State = NodeState.Suspected;

            Should.Throw<ClusterReplicationException>(() =>
                ctx.Clustered.EnqueueToPartition(NewMessage(QueueName), partition));
            ctx.Replication.Calls.ShouldBeEmpty();
        });
    }

    [Fact]
    public async Task synchronous_writes_continue_with_one_copy_and_a_warning_once_the_replica_is_dead()
    {
        await ClusterScenarioAsync(ctx =>
        {
            var partition = ctx.PartitionsWhere(a => a.PrimaryNodeId == ctx.Local.NodeId).First();
            var remote = ctx.Remotes[0];

            // Unreachable but still assigned: the caller learns that the write has one copy
            remote.State = NodeState.Suspected;
            Should.Throw<ClusterReplicationException>(() => ctx.Clustered.EnqueueToPartition(NewMessage(QueueName), partition));

            remote.State = NodeState.Dead;
            ctx.Coordinator.Raise(ClusterMembershipChangeType.NodeDead, remote);
            var message = NewMessage(QueueName);
            ctx.Clustered.EnqueueToPartition(message, partition);

            ctx.Queue.Store.GetMessage(PartitionQueue(partition), message.Id).ShouldNotBeNull();
            ctx.Replication.CallsSnapshot().ShouldBeEmpty();
            ctx.Logger.ErrorMessages.ShouldContain(m => m.Contains("have no replica left") && m.Contains("single copy"));
        });
    }

    [Fact]
    public async Task requiring_a_replica_rejects_writes_before_storing_them_until_a_replica_is_available()
    {
        await ClusterScenarioAsync(ctx =>
        {
            var partition = ctx.PartitionsWhere(a => a.PrimaryNodeId == ctx.Local.NodeId).First();
            var remote = ctx.Remotes[0];
            var message = NewMessage(QueueName);

            void ShouldReject()
            {
                Should.Throw<ClusterReplicationException>(() => ctx.Clustered.EnqueueToPartition(message, partition))
                    .Message.ShouldContain("not stored");
                ctx.Queue.Store.PersistedIncoming(PartitionQueue(partition)).ShouldBeEmpty();
                ctx.Queue.Store.PersistedOutgoing().ShouldBeEmpty();
            }

            remote.State = NodeState.Suspected;
            ShouldReject();

            remote.State = NodeState.Dead;
            ctx.Coordinator.Raise(ClusterMembershipChangeType.NodeDead, remote);
            ctx.Assignment.GetAssignment(QueueName, partition)!.ReplicaNodeId.ShouldBe(Guid.Empty);
            ShouldReject();

            remote.State = NodeState.Active;
            ctx.Coordinator.Raise(ClusterMembershipChangeType.NodeRecovered, remote);
            ctx.Clustered.EnqueueToPartition(message, partition);
            ctx.Replication.CallsSnapshot().ShouldHaveSingleItem().Messages.ShouldHaveSingleItem().Id.ShouldBe(message.Id);
        }, configure: c => c.RequireReplicaForWrites = true);
    }

    [Theory]
    [InlineData(ReplicationMode.Asynchronous, 2)]
    [InlineData(ReplicationMode.Synchronous, 1)]
    public void validate_rejects_requiring_a_replica_without_synchronous_replication(ReplicationMode mode, int replicationFactor)
    {
        var config = new ClusterConfiguration
        {
            RequireReplicaForWrites = true,
            ReplicationMode = mode,
            ReplicationFactor = replicationFactor
        };

        Should.Throw<ArgumentException>(config.Validate).ParamName.ShouldBe(nameof(ClusterConfiguration.RequireReplicaForWrites));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task open_receive_stops_when_the_partition_moves_to_another_node(bool batch)
    {
        await ClusterScenarioAsync(async (ctx, token) =>
        {
            var partition = LosePartitionOnJoin;
            ctx.Clustered.EnqueueToPartition(NewMessage(QueueName), partition);
            ctx.Clustered.EnqueueToPartition(NewMessage(QueueName), partition);
            await using var stream = (batch
                ? ctx.Clustered.ReceiveBatchFromPartition(QueueName, partition, 1, 0, 20, token).Select(b => b.Messages[0].Id)
                : ctx.Clustered.ReceiveFromPartition(QueueName, partition, 20, token).Select(c => c.Message.Id)).GetAsyncEnumerator(token);
            (await stream.MoveNextAsync()).ShouldBeTrue();

            ctx.JoinSecondNode();

            // Both messages are still in the local store, but now belong to the other node
            ctx.Queue.Store.PersistedIncoming(PartitionQueue(partition)).Count().ShouldBe(2);
            (await stream.MoveNextAsync()).ShouldBeFalse();
        }, nodeCount: 1, nodeIds: OrderedNodeIds);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task waiting_receive_stops_when_the_partition_moves_to_another_node(bool collectingBatch)
    {
        await ClusterScenarioAsync(async (ctx, token) =>
        {
            var partition = LosePartitionOnJoin;
            if (collectingBatch)
                ctx.Clustered.EnqueueToPartition(NewMessage(QueueName), partition);

            // Without messages the receive is idle; with one it waits a minute for the batch to fill up
            await using var stream = ctx.Clustered.ReceiveBatchFromPartition(QueueName, partition, 10, 60_000, 20, token).GetAsyncEnumerator(token);
            var next = stream.MoveNextAsync().AsTask();
            await DeterministicDelayAsync(100, token);
            next.IsCompleted.ShouldBeFalse();

            ctx.JoinSecondNode();

            (await next.WaitAsync(TimeSpan.FromSeconds(2), token)).ShouldBeFalse();
        }, nodeCount: 1, nodeIds: OrderedNodeIds);
    }

    [Fact]
    public async Task second_receive_waiting_for_the_partition_ends_when_ownership_moves()
    {
        await ClusterScenarioAsync(async (ctx, token) =>
        {
            var partition = LosePartitionOnJoin;
            ctx.Clustered.EnqueueToPartition(NewMessage(QueueName), partition);
            await using var first = ctx.Clustered.ReceiveFromPartition(QueueName, partition, 20, token).GetAsyncEnumerator(token);
            (await first.MoveNextAsync()).ShouldBeTrue();
            await using var second = ctx.Clustered.ReceiveFromPartition(QueueName, partition, 20, token).GetAsyncEnumerator(token);
            var waiting = second.MoveNextAsync().AsTask();
            waiting.IsCompleted.ShouldBeFalse();

            ctx.JoinSecondNode();

            (await waiting.WaitAsync(TimeSpan.FromSeconds(2), token)).ShouldBeFalse();
        }, nodeCount: 1, nodeIds: OrderedNodeIds);
    }

    [Fact]
    public async Task receive_from_partitions_continues_with_the_partitions_the_node_still_owns()
    {
        await ClusterScenarioAsync(async (ctx, token) =>
        {
            const int kept = 0;
            var lost = LosePartitionOnJoin;
            ctx.Clustered.EnqueueToPartition(NewMessage(QueueName), lost);
            await using var stream = ctx.Clustered.ReceiveFromPartitions(QueueName, [lost, kept], 20, token).GetAsyncEnumerator(token);
            (await stream.MoveNextAsync()).ShouldBeTrue();
            stream.Current.Message.QueueString.ShouldBe(PartitionQueue(lost));

            ctx.JoinSecondNode();
            for (var i = 0; i < 3; i++)
            {
                var message = NewMessage(QueueName);
                ctx.Clustered.EnqueueToPartition(message, kept);
                (await stream.MoveNextAsync()).ShouldBeTrue();
                stream.Current.Message.Id.ShouldBe(message.Id);
                stream.Current.QueueContext.SuccessfullyReceived();
                stream.Current.QueueContext.CommitChanges();
            }

            ctx.Queue.Store.PersistedIncoming(PartitionQueue(lost)).ShouldHaveSingleItem();
        }, nodeCount: 1, nodeIds: OrderedNodeIds);
    }

    [Fact]
    public async Task receive_continues_when_another_partition_moves()
    {
        await ClusterScenarioAsync(async (ctx, token) =>
        {
            const int kept = 0;
            await using var stream = ctx.Clustered.ReceiveFromPartition(QueueName, kept, 20, token).GetAsyncEnumerator(token);
            var next = stream.MoveNextAsync().AsTask();

            ctx.JoinSecondNode();
            var message = NewMessage(QueueName);
            ctx.Clustered.EnqueueToPartition(message, kept);

            (await next).ShouldBeTrue();
            stream.Current.Message.Id.ShouldBe(message.Id);
        }, nodeCount: 1, nodeIds: OrderedNodeIds);
    }

    // With nodes ordered by ID, the local (first) node keeps partition 0 and hands over partition 1.
    private const int LosePartitionOnJoin = 1;
    private static readonly Guid[] OrderedNodeIds =
        [.. Enumerable.Range(1, 5).Select(i => new Guid($"00000000-0000-0000-0000-00000000000{i}"))];

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task new_primary_passes_recovered_messages_on_to_the_new_replica(bool acknowledgeFirstAttempt)
    {
        await HandoffScenarioAsync(async (ctx, recovery, token) =>
        {
            var replica = ctx.Remotes[1];
            if (!acknowledgeFirstAttempt)
                ctx.Replication.Acknowledge = false;
            var message = NewMessage(PartitionQueue(HandoffPartition));

            recovery.SetResult([message]);

            if (!acknowledgeFirstAttempt)
            {
                await WaitUntilAsync(() => ctx.Replication.CallsSnapshot().Length > 0, token);
                ctx.Replication.Acknowledge = true;
                await WaitUntilAsync(() => ctx.Replication.CallsSnapshot().Length > 1, token);
            }

            await WaitForCopyAsync(ctx, replica, message, token);
            ctx.Queue.Store.GetMessage(PartitionQueue(HandoffPartition), message.Id).ShouldNotBeNull();
            // The source node already has it
            ctx.Replication.CallsSnapshot().ShouldAllBe(c => c.Endpoint.Port == ReplicationPort(ctx, replica));
        });
    }

    [Fact]
    public async Task new_primary_copies_the_partition_to_a_replica_assigned_after_the_recovery()
    {
        await HandoffScenarioAsync(async (ctx, recovery, token) =>
        {
            var message = NewMessage(PartitionQueue(HandoffPartition));
            recovery.SetResult([message]);
            await WaitForCopyAsync(ctx, ctx.Remotes[1], message, token);

            // Node 3 is replaced by node 4, so this node keeps the partition but gets another replica
            ctx.Remotes[1].State = NodeState.Dead;
            var replacement = ctx.AddRemote(OrderedNodeIds[3]);
            ctx.Coordinator.Raise(ClusterMembershipChangeType.NodeDead, ctx.Remotes[1]);
            ctx.Assignment.GetAssignment(QueueName, HandoffPartition)!.ReplicaNodeId.ShouldBe(replacement.NodeId);

            await WaitForCopyAsync(ctx, replacement, message, token);
        });
    }

    [Fact]
    public async Task recovering_node_passes_messages_on_when_the_partition_moved_during_the_recovery()
    {
        await HandoffScenarioAsync(async (ctx, recovery, token) =>
        {
            // A new last node becomes the primary of the partition while this node is still copying it
            var newPrimary = ctx.AddRemote(LastNodeId);
            ctx.Coordinator.Raise(ClusterMembershipChangeType.NodeJoined, newPrimary);
            ctx.Assignment.GetAssignment(QueueName, HandoffPartition)!.PrimaryNodeId.ShouldBe(newPrimary.NodeId);
            var message = NewMessage(PartitionQueue(HandoffPartition));

            recovery.SetResult([message]);

            await WaitForCopyAsync(ctx, newPrimary, message, token);
        });
    }

    [Fact]
    public async Task new_primary_passes_messages_it_already_held_on_to_the_new_replica()
    {
        // Not part of what this node recovers, because it is already in the local store
        var message = NewMessage(PartitionQueue(HandoffPartition));
        await HandoffScenarioAsync(async (ctx, recovery, token) =>
        {
            recovery.SetResult([message]);

            await WaitForCopyAsync(ctx, ctx.Remotes[1], message, token);
        }, alreadyHeld: message);
    }

    [Fact]
    public async Task primary_copies_writes_accepted_without_a_replica_when_the_replica_returns()
    {
        await ClusterScenarioAsync(async (ctx, token) =>
        {
            var partition = ctx.PartitionsWhere(a => a.PrimaryNodeId == ctx.Local.NodeId).First();
            var remote = ctx.Remotes[0];
            remote.State = NodeState.Dead;
            ctx.Coordinator.Raise(ClusterMembershipChangeType.NodeDead, remote);
            var message = NewMessage(QueueName);
            ctx.Clustered.EnqueueToPartition(message, partition);
            ctx.Replication.CallsSnapshot().ShouldBeEmpty();

            // The remote node may never have noticed the outage, so it does not ask for these messages
            remote.State = NodeState.Active;
            ctx.Coordinator.Raise(ClusterMembershipChangeType.NodeRecovered, remote);

            await WaitForCopyAsync(ctx, remote, message, token);
        }, nodeCount: 2);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task write_uses_the_replica_assigned_while_it_was_stored(bool replaced)
    {
        await ClusterScenarioAsync(ctx =>
        {
            var partition = ctx.PartitionsWhere(a => a.PrimaryNodeId == ctx.Local.NodeId).First();
            var old = ctx.NodeById(ctx.Assignment.GetAssignment(QueueName, partition)!.ReplicaNodeId);
            var other = ctx.Remotes.Single(r => r.NodeId != old.NodeId);
            var changing = new ChangingPartitionAssignmentDecorator(ctx.Assignment,
                beforeSecondRead: a => a.ReplicaNodeId = replaced ? other.NodeId : ctx.Local.NodeId);
            using var clustered = new ClusteredPartitionedQueueDecorator(ctx.Partitioned, ctx.Coordinator, changing, ctx.Replication,
                ctx.Config, new RecordingLogger<ClusteredPartitionedQueueDecorator>(OutputWriter, LogLevel.Information));
            var message = NewMessage(QueueName);

            if (replaced)
            {
                clustered.EnqueueToPartition(message, partition);
                ctx.Replication.CallsSnapshot().ShouldHaveSingleItem().Endpoint.Port.ShouldBe(ReplicationPort(ctx, other));
            }
            else
            {
                // The local copy is the only one, so it must not be counted twice
                Should.Throw<ClusterReplicationException>(() => clustered.EnqueueToPartition(message, partition));
            }
        }, nodeCount: 3, configure: c => c.RequireReplicaForWrites = true);
    }

    private sealed class ChangingPartitionAssignmentDecorator(IPartitionAssignment inner, Action<PartitionReplica> beforeSecondRead)
        : IPartitionAssignment
    {
        private int _reads;

        public PartitionReplica? GetAssignment(string queueName, int partitionIndex)
        {
            var assignment = inner.GetAssignment(queueName, partitionIndex);
            if (assignment != null && ++_reads == 2)
                beforeSecondRead(assignment);
            return assignment;
        }

        public IReadOnlyList<PartitionReplica> GetAssignments(string queueName) => inner.GetAssignments(queueName);
        public IReadOnlyList<PartitionReplica> GetPrimaryPartitions(Guid nodeId) => inner.GetPrimaryPartitions(nodeId);
        public IReadOnlyList<PartitionReplica> GetReplicaPartitions(Guid nodeId) => inner.GetReplicaPartitions(nodeId);
        public void AssignPartitions(string queueName, int partitionCount, IReadOnlyList<NodeInfo> activeNodes) =>
            inner.AssignPartitions(queueName, partitionCount, activeNodes);
        public void Rebalance(IReadOnlyList<NodeInfo> activeNodes) => inner.Rebalance(activeNodes);
        public PartitionReplica? PromoteReplica(string queueName, int partitionIndex) => inner.PromoteReplica(queueName, partitionIndex);

        public event EventHandler<PartitionAssignmentChangedEventArgs>? AssignmentChanged
        {
            add => inner.AssignmentChanged += value;
            remove => inner.AssignmentChanged -= value;
        }
    }

    private const int HandoffPartition = 3;
    private static readonly Guid LastNodeId = new("00000000-0000-0000-0000-000000000009");

    /// <summary>
    /// Nodes 1, 2 (local), 3 and 5 are active and partition 3 belongs to nodes 5 and 1. Node 1 leaves, so
    /// it moves to nodes 2 and 3. The scenario decides when the copy from node 5 delivers its messages.
    /// </summary>
    private Task HandoffScenarioAsync(Func<ClusterScenario, TaskCompletionSource<Message[]>, CancellationToken, Task> scenario,
        Message? alreadyHeld = null) =>
        ClusterScenarioAsync(async (ctx, token) =>
        {
            if (alreadyHeld is { } held)
                ctx.Queue.Store.StoreIncoming(held);
            var before = ctx.Assignment.GetAssignment(QueueName, HandoffPartition)!;
            (before.PrimaryNodeId, before.ReplicaNodeId).ShouldBe((OrderedNodeIds[4], OrderedNodeIds[0]));
            var recovery = new TaskCompletionSource<Message[]>(TaskCreationOptions.RunContinuationsAsynchronously);
            ctx.Replication.AsyncSyncHandler = async (queueName, after) =>
                queueName == PartitionQueue(HandoffPartition) && after == null ? await recovery.Task : [];

            ctx.Remotes[0].State = NodeState.Draining;
            ctx.Coordinator.Raise(ClusterMembershipChangeType.NodeLeft, ctx.Remotes[0]);
            var after = ctx.Assignment.GetAssignment(QueueName, HandoffPartition)!;
            (after.PrimaryNodeId, after.ReplicaNodeId).ShouldBe((OrderedNodeIds[1], OrderedNodeIds[2]));

            await scenario(ctx, recovery, token);
        }, nodeCount: 4, nodeIds: [OrderedNodeIds[1], OrderedNodeIds[0], OrderedNodeIds[2], OrderedNodeIds[4]]);

    private static int ReplicationPort(ClusterScenario ctx, NodeInfo node) => node.QueueEndpoint.Port + ctx.Config.GossipPortOffset + 1;

    private static Task WaitForCopyAsync(ClusterScenario ctx, NodeInfo target, Message message, CancellationToken token) =>
        WaitUntilAsync(() => ctx.Replication.CallsSnapshot().Any(c =>
            c.Endpoint.Port == ReplicationPort(ctx, target) && c.Messages.Any(m => m.Id.Equals(message.Id))), token);

    [Fact]
    public async Task asynchronous_mode_does_not_throw_when_replica_does_not_acknowledge()
    {
        await ClusterScenarioAsync(ctx =>
        {
            ctx.Replication.Acknowledge = false;
            var partition = ctx.PartitionsWhere(a => a.PrimaryNodeId == ctx.Local.NodeId).First();

            Should.NotThrow(() => ctx.Clustered.EnqueueToPartition(NewMessage(QueueName), partition));
            ctx.Replication.Calls.Count.ShouldBe(1);
        }, configure: c => c.ReplicationMode = ReplicationMode.Asynchronous);
    }

    [Fact]
    public async Task replication_factor_one_assigns_no_replicas_and_never_replicates()
    {
        await ClusterScenarioAsync(ctx =>
        {
            ctx.Assignment.GetAssignments(QueueName).ShouldAllBe(a => a.ReplicaNodeId == Guid.Empty);

            var partition = ctx.PartitionsWhere(a => a.PrimaryNodeId == ctx.Local.NodeId).First();
            ctx.Clustered.EnqueueToPartition(NewMessage(QueueName), partition);

            ctx.Replication.Calls.ShouldBeEmpty();
        }, configure: c => c.ReplicationFactor = 1);
    }

    [Fact]
    public async Task enqueue_without_assignment_falls_back_to_local_enqueue()
    {
        await ClusterScenarioAsync(ctx =>
        {
            ctx.Partitioned.CreatePartitionedQueue("unassigned", 2);
            var message = NewMessage("unassigned", "payload");

            ctx.Clustered.EnqueueToPartition(message, 1);

            ctx.Queue.Store.PersistedIncoming(PartitionConstants.FormatPartitionQueueName("unassigned", 1))
                .Select(m => m.Id).ShouldContain(message.Id);
            ctx.Replication.Calls.ShouldBeEmpty();
        });
    }

    [Fact]
    public async Task active_partitions_only_include_partitions_owned_as_primary()
    {
        await ClusterScenarioAsync(ctx =>
        {
            // Put a message in every partition directly, bypassing cluster routing
            for (var p = 0; p < PartitionCount; p++)
                ctx.Partitioned.EnqueueToPartition(NewMessage(QueueName), p);

            var owned = ctx.PartitionsWhere(a => a.PrimaryNodeId == ctx.Local.NodeId);

            ctx.Partitioned.GetActivePartitions(QueueName).Length.ShouldBe(PartitionCount);
            ctx.Clustered.GetActivePartitions(QueueName).ShouldBe(owned, ignoreOrder: true);
            ctx.Clustered.GetAvailablePartitions(QueueName).ShouldBe(owned, ignoreOrder: true);
        });
    }

    [Fact]
    public async Task start_cluster_assigns_existing_partitioned_queues()
    {
        await ClusterScenarioAsync(ctx =>
        {
            ctx.Partitioned.CreatePartitionedQueue("payments", 3);
            ctx.Assignment.GetAssignments("payments").ShouldBeEmpty();

            ctx.Clustered.StartCluster();
            ctx.Clustered.StartCluster(); // idempotent

            ctx.Assignment.GetAssignments("payments").Count.ShouldBe(3);
            ctx.Replication.ListenCalls.ShouldBe(1);
            ctx.Coordinator.JoinCalls.ShouldBe(1);
        });
    }

    [Fact]
    public async Task start_cluster_surfaces_listener_bind_failures()
    {
        await ClusterScenarioAsync(ctx =>
        {
            ctx.Replication.ListenFailure = new SocketException((int)SocketError.AddressAlreadyInUse);

            Should.Throw<SocketException>(() => ctx.Clustered.StartCluster());
        });
    }

    [Fact]
    public async Task node_leaving_moves_its_partitions_and_syncs_from_previous_replica()
    {
        await ClusterScenarioAsync(ctx =>
        {
            var remote = ctx.Remotes[0];
            var taken = ctx.PartitionsWhere(a => a.PrimaryNodeId == remote.NodeId);

            remote.State = NodeState.Draining;
            ctx.Coordinator.Raise(ClusterMembershipChangeType.NodeLeft, remote);

            ctx.Assignment.GetAssignments(QueueName).ShouldAllBe(a => a.PrimaryNodeId == ctx.Local.NodeId);
            // The departed node cannot serve a sync and this node was its replica, so there is
            // no other source: the partitions are served from the local replica copy.
            ctx.Replication.SyncRequests.ShouldBeEmpty();
            taken.ShouldNotBeEmpty();
        });
    }

    [Fact]
    public async Task node_joining_takes_over_partitions_and_local_node_syncs_new_replicas()
    {
        await ClusterScenarioAsync(ctx =>
        {
            // Start as a single-node cluster: this node owns everything
            ctx.Assignment.GetAssignments(QueueName).ShouldAllBe(a => a.PrimaryNodeId == ctx.Local.NodeId);

            var joined = ctx.AddRemote();
            ctx.Coordinator.Raise(ClusterMembershipChangeType.NodeJoined, joined);

            var assignments = ctx.Assignment.GetAssignments(QueueName);
            assignments.Count(a => a.PrimaryNodeId == joined.NodeId).ShouldBe(PartitionCount / 2);
            assignments.ShouldAllBe(a => a.ReplicaNodeId != Guid.Empty && a.ReplicaNodeId != a.PrimaryNodeId);

            // This node cannot tell whether it or the other node is the newcomer, so on first
            // contact it pulls every partition: as replica of the ones it handed over, and as
            // primary of the ones it keeps, which the other node may have owned until now.
            ctx.Replication.SyncRequests.Select(r => r.QueueName)
                .ShouldBe(assignments.Select(a => a.PartitionKey), ignoreOrder: true);
        }, nodeCount: 1);
    }

    [Fact]
    public async Task node_recovering_does_not_pull_partitions_the_local_node_kept_as_primary()
    {
        await ClusterScenarioAsync(ctx =>
        {
            // The peer dies and comes back: this node stayed primary throughout, so pulling its
            // own partitions would only redeliver messages that were already consumed.
            var remote = ctx.Remotes[0];
            var kept = ctx.Assignment.GetAssignments(QueueName)
                .Where(a => a.PrimaryNodeId == ctx.Local.NodeId).Select(a => a.PartitionKey).ToList();

            remote.State = NodeState.Dead;
            ctx.Coordinator.Raise(ClusterMembershipChangeType.NodeDead, remote);
            remote.State = NodeState.Active;
            ctx.Coordinator.Raise(ClusterMembershipChangeType.NodeRecovered, remote);

            kept.ShouldNotBeEmpty();
            ctx.Replication.SyncRequests.Select(r => r.QueueName).ShouldNotContain(q => kept.Contains(q));
        });
    }

    [Fact]
    public async Task catch_up_sync_pages_through_source_using_last_message_as_cursor()
    {
        await ClusterScenarioAsync(ctx =>
        {
            var pages = new Dictionary<string, Message[]>();
            ctx.Replication.SyncHandler = (queueName, after) =>
            {
                lock (pages)
                {
                    if (!pages.TryGetValue(queueName, out var messages))
                        pages[queueName] = messages = [NewMessage(queueName), NewMessage(queueName), NewMessage(queueName)];

                    if (after == null) return messages[..2];
                    if (messages[1].Id.Equals(after)) return messages[2..];
                    return [];
                }
            };

            var joined = ctx.AddRemote();
            ctx.Coordinator.Raise(ClusterMembershipChangeType.NodeJoined, joined);

            pages.ShouldNotBeEmpty();
            foreach (var (queueName, messages) in pages)
            {
                ctx.Replication.SyncRequests.Where(r => r.QueueName == queueName).Select(r => r.AfterMessageId)
                    .ShouldBe([null, messages[1].Id, messages[2].Id]);
                ctx.Queue.Store.PersistedIncoming(queueName).Select(m => m.Id)
                    .ShouldBe(messages.Select(m => m.Id), ignoreOrder: true);
            }
        }, nodeCount: 1);
    }

    [Fact]
    public async Task catch_up_sync_retries_a_failed_page()
    {
        await ClusterScenarioAsync(ctx =>
        {
            var failed = new HashSet<string>();
            ctx.Replication.SyncHandler = (queueName, after) =>
            {
                lock (failed)
                {
                    if (failed.Add(queueName))
                        throw new ClusterReplicationException(queueName, "source unavailable");
                    return after == null ? [NewMessage(queueName)] : [];
                }
            };

            var joined = ctx.AddRemote();
            ctx.Coordinator.Raise(ClusterMembershipChangeType.NodeJoined, joined);

            // Every partition fails once, then succeeds with one message and an empty page.
            SpinWait.SpinUntil(() =>
            {
                lock (ctx.Replication.SyncRequests)
                    return ctx.Replication.SyncRequests.Count == failed.Count * 3;
            }, TimeSpan.FromSeconds(4)).ShouldBeTrue();

            failed.ShouldNotBeEmpty();
            foreach (var queueName in failed)
                SpinWait.SpinUntil(() => ctx.Queue.Store.PersistedIncoming(queueName).Any(), TimeSpan.FromSeconds(1)).ShouldBeTrue();
        }, nodeCount: 1);
    }

    [Fact]
    public async Task replication_protocol_syncs_partition_larger_than_payload_limit_in_ordered_pages()
    {
        await ReplicationScenarioAsync(async (store, primary, replicaEndpoint, token) =>
        {
            var partitionQueueName = PartitionConstants.FormatPartitionQueueName(QueueName, 0);
            var stored = Enumerable.Range(0, 6)
                .Select(_ => Message.Create(data: new byte[600], queue: partitionQueueName))
                .ToList();
            store.StoreIncoming(stored);

            var synced = new List<Message>();
            var pageCount = 0;
            MessageId? cursor = null;
            while (true)
            {
                var page = await primary.SyncPartitionAsync(replicaEndpoint, partitionQueueName, cursor, token);
                if (page.Count == 0) break;
                pageCount++;
                synced.AddRange(page);
                cursor = page[^1].Id;
            }

            pageCount.ShouldBeGreaterThan(1);
            synced.Select(m => m.Id).ShouldBe(stored.Select(m => m.Id), ignoreOrder: true);
        }, maxPayloadBytes: 4096);
    }

    [Fact]
    public async Task replication_protocol_sync_throws_when_source_is_unreachable()
    {
        await ReplicationScenarioAsync(async (_, primary, _, token) =>
        {
            var unreachable = new IPEndPoint(IPAddress.Loopback, GetFreePort());
            var partitionQueueName = PartitionConstants.FormatPartitionQueueName(QueueName, 0);

            var ex = await Should.ThrowAsync<ClusterReplicationException>(() =>
                primary.SyncPartitionAsync(unreachable, partitionQueueName, null, token));

            ex.PartitionKey.ShouldBe(partitionQueueName);
            ex.InnerException.ShouldNotBeNull();
        });
    }

    [Fact]
    public async Task replication_protocol_round_trips_messages_with_headers()
    {
        await ReplicationScenarioAsync(async (store, primary, replicaEndpoint, token) =>
        {
            var partitionQueueName = PartitionConstants.FormatPartitionQueueName(QueueName, 0);
            var message = Message.Create(
                data: Encoding.UTF8.GetBytes("payload"),
                queue: partitionQueueName,
                partitionKey: "customer-1",
                headers: new Dictionary<string, string> { ["tenant"] = "acme" });

            var acked = await primary.ReplicateAsync(replicaEndpoint, partitionQueueName, [message], epoch: 1, token);
            acked.ShouldBeTrue();

            var stored = store.PersistedIncoming(partitionQueueName).ShouldHaveSingleItem();
            stored.Id.ShouldBe(message.Id);
            stored.GetHeadersDictionary()["tenant"].ShouldBe("acme");

            var synced = await primary.SyncPartitionAsync(replicaEndpoint, partitionQueueName, afterMessageId: null, token);
            var syncedMessage = synced.ShouldHaveSingleItem();
            syncedMessage.Id.ShouldBe(message.Id);
            syncedMessage.SentAt.ShouldBe(message.SentAt);
            syncedMessage.GetHeadersDictionary()["tenant"].ShouldBe("acme");

            var afterLast = await primary.SyncPartitionAsync(replicaEndpoint, partitionQueueName, message.Id, token);
            afterLast.ShouldBeEmpty();
        });
    }

    [Fact]
    public async Task replication_protocol_rejects_writes_outside_the_requested_partition_queue()
    {
        await ReplicationScenarioAsync(async (store, primary, replicaEndpoint, token) =>
        {
            var partitionQueueName = PartitionConstants.FormatPartitionQueueName(QueueName, 0);

            // A non-partition queue name is rejected
            var plain = NewMessage(QueueName);
            (await primary.ReplicateAsync(replicaEndpoint, QueueName, [plain], epoch: 1, token)).ShouldBeFalse();

            // A message whose queue does not match the request is rejected
            var mismatched = NewMessage(PartitionConstants.FormatPartitionQueueName(QueueName, 1));
            (await primary.ReplicateAsync(replicaEndpoint, partitionQueueName, [mismatched], epoch: 1, token)).ShouldBeFalse();

            store.PersistedIncoming(QueueName).ShouldBeEmpty();
            store.PersistedIncoming(partitionQueueName).ShouldBeEmpty();
            (await primary.SyncPartitionAsync(replicaEndpoint, QueueName, null, token)).ShouldBeEmpty();
        });
    }

    [Fact]
    public async Task replication_protocol_drops_oversized_frames()
    {
        await ReplicationScenarioAsync(async (store, _, replicaEndpoint, token) =>
        {
            using var client = new TcpClient();
            await client.ConnectAsync(replicaEndpoint, token);
            var stream = client.GetStream();
            await stream.WriteAsync(BitConverter.GetBytes(int.MaxValue), token);

            // The listener closes the connection instead of allocating the requested buffer
            var buffer = new byte[1];
            (await stream.ReadAsync(buffer, token)).ShouldBe(0);
        }, maxPayloadBytes: 1024);
    }

    [Fact]
    public async Task replica_trim_removes_copies_of_consumed_messages_only()
    {
        await TrimScenarioAsync(async (ctx, owned, token) =>
        {
            // Every owned partition gets one message that is consumed and one that is not.
            var consumed = new Dictionary<string, MessageId>();
            foreach (var partition in owned)
            {
                ctx.Clustered.EnqueueToPartition(NewMessage(QueueName), partition);
                var context = await ReceiveOneAsync(ctx, partition, token);
                context.QueueContext.SuccessfullyReceived();
                context.QueueContext.CommitChanges();
                consumed[PartitionQueue(partition)] = context.Message.Id;
                ctx.Clustered.EnqueueToPartition(NewMessage(QueueName), partition);
            }

            await WaitUntilAsync(() => consumed.Keys.All(q => ctx.Replication.TrimRequestsSnapshot().Any(r => r.QueueName == q)), token);

            var trims = ctx.Replication.TrimRequestsSnapshot();
            trims.ToDictionary(r => r.QueueName, r => r.MessageIds.ShouldHaveSingleItem()).ShouldBe(consumed, ignoreOrder: true);
            foreach (var trim in trims)
            {
                var assignment = ctx.Assignment.GetAssignments(QueueName).Single(a => a.PartitionKey == trim.QueueName);
                trim.Endpoint.Port.ShouldBe(ctx.NodeById(assignment.ReplicaNodeId).QueueEndpoint.Port + ctx.Config.GossipPortOffset + 1);
            }
        });
    }

    [Fact]
    public async Task replica_trim_keeps_copies_until_the_consumer_commits()
    {
        await TrimScenarioAsync(async (ctx, owned, token) =>
        {
            ctx.Clustered.EnqueueToPartition(NewMessage(QueueName), owned[0]);
            var context = await ReceiveOneAsync(ctx, owned[0], token);
            context.QueueContext.SuccessfullyReceived();

            await DeterministicDelayAsync(200, token);
            ctx.Replication.TrimRequestsSnapshot().ShouldBeEmpty();

            context.QueueContext.CommitChanges();
            await WaitForTrimAsync(ctx, context.Message.Id, token);
        });
    }

    [Fact]
    public async Task replica_trim_waits_for_the_grace_period_after_consumption()
    {
        await TrimScenarioAsync(async (ctx, owned, token) =>
        {
            // The age of the message itself does not matter, only when it was consumed.
            var created = NewMessage(QueueName);
            var old = new Message(created.Id, created.Data, created.Queue, DateTime.UtcNow.AddHours(-1));
            ctx.Clustered.EnqueueToPartition(old, owned[0]);
            await ConsumeAsync(ctx, owned[0], token);

            await DeterministicDelayAsync(200, token);
            ctx.Replication.TrimRequestsSnapshot().ShouldBeEmpty();
        }, gracePeriod: TimeSpan.FromMinutes(1));
    }

    [Fact]
    public async Task replica_trim_keeps_copies_of_delayed_messages_until_they_are_consumed()
    {
        await TrimScenarioAsync(async (ctx, owned, token) =>
        {
            ctx.Clustered.EnqueueToPartition(NewMessage(QueueName), owned[0]);
            var context = await ReceiveOneAsync(ctx, owned[0], token);
            context.QueueContext.ReceiveLater(TimeSpan.FromMilliseconds(400));
            context.QueueContext.CommitChanges();
            ctx.Queue.Store.GetMessage(PartitionQueue(owned[0]), context.Message.Id).ShouldBeNull();

            await DeterministicDelayAsync(200, token);
            ctx.Replication.TrimRequestsSnapshot().ShouldBeEmpty();

            (await ConsumeAsync(ctx, owned[0], token)).ShouldBe(context.Message.Id);
            await WaitForTrimAsync(ctx, context.Message.Id, token);
        });
    }

    [Theory]
    [InlineData("requeue")]
    [InlineData("consume")]
    [InlineData("clear")]
    public async Task replica_trim_keeps_copies_of_dead_lettered_messages_until_they_are_settled(string settle)
    {
        await TrimScenarioAsync(async (ctx, owned, token) =>
        {
            // Out of attempts, so the delay dead-letters the message
            var message = Message.Create(data: Encoding.UTF8.GetBytes("payload"), queue: QueueName, maxAttempts: 1);
            ctx.Clustered.EnqueueToPartition(message, owned[0]);
            var context = await ReceiveOneAsync(ctx, owned[0], token);
            context.QueueContext.ReceiveLater(TimeSpan.FromMinutes(1));
            context.QueueContext.CommitChanges();
            ctx.Queue.Store.GetMessage(DeadLetterConstants.QueueName, message.Id).ShouldNotBeNull();

            await DeterministicDelayAsync(300, token);
            ctx.Replication.TrimRequestsSnapshot().ShouldBeEmpty();

            switch (settle)
            {
                case "requeue":
                    ctx.Clustered.RequeueDeadLetterMessages().ShouldBe(1);
                    (await ConsumeAsync(ctx, owned[0], token)).ShouldBe(message.Id);
                    break;
                case "consume":
                    await foreach (var dead in ctx.Clustered.Receive(DeadLetterConstants.QueueName, 20, token))
                    {
                        dead.QueueContext.SuccessfullyReceived();
                        dead.QueueContext.CommitChanges();
                        break;
                    }

                    break;
                default:
                    ctx.Clustered.ClearDeadLetterQueue().ShouldBe(1);
                    break;
            }

            await WaitForTrimAsync(ctx, message.Id, token);
            ctx.Replication.TrimRequestsSnapshot().ShouldAllBe(r => r.QueueName == PartitionQueue(owned[0]));
        });
    }

    [Fact]
    public async Task replica_trim_keeps_copies_of_messages_moved_back_into_their_partition()
    {
        await TrimScenarioAsync(async (ctx, owned, token) =>
        {
            ctx.Clustered.EnqueueToPartition(NewMessage(QueueName), owned[0]);
            var context = await ReceiveOneAsync(ctx, owned[0], token);
            context.QueueContext.MoveTo("test");
            context.QueueContext.CommitChanges();
            await foreach (var moved in ctx.Clustered.Receive("test", 20, token))
            {
                moved.QueueContext.MoveTo(PartitionQueue(owned[0]));
                moved.QueueContext.CommitChanges();
                break;
            }

            await DeterministicDelayAsync(800, token);
            ctx.Replication.TrimRequestsSnapshot().ShouldBeEmpty();
        }, gracePeriod: TimeSpan.FromMilliseconds(400));
    }

    [Fact]
    public async Task replica_trim_keeps_copies_when_the_commit_fails()
    {
        await TrimScenarioAsync(async (ctx, owned, token) =>
        {
            ctx.Clustered.EnqueueToPartition(NewMessage(QueueName), owned[0]);
            var context = await ReceiveOneAsync(ctx, owned[0], token);
            context.QueueContext.MoveTo("missing-queue");
            Should.Throw<QueueDoesNotExistException>(context.QueueContext.CommitChanges);

            // Gone from the store, so only the discarded record keeps the copy from being trimmed
            ctx.Queue.Store.DeleteIncoming([context.Message]);
            await DeterministicDelayAsync(300, token);
            ctx.Replication.TrimRequestsSnapshot().ShouldBeEmpty();
        });
    }

    [Fact]
    public async Task replica_trim_tracks_each_message_of_a_batch()
    {
        await TrimScenarioAsync(async (ctx, owned, token) =>
        {
            var messages = Enumerable.Range(0, 9).Select(_ => NewMessage(QueueName)).ToArray();
            foreach (var message in messages)
                ctx.Clustered.EnqueueToPartition(message, owned[0]);

            IBatchQueueContext? batch = null;
            await foreach (var received in ctx.Clustered.ReceiveBatchFromPartition(QueueName, owned[0], cancellationToken: token))
            {
                batch = received;
                break;
            }

            batch.ShouldNotBeNull();
            batch.Messages.Length.ShouldBe(messages.Length);
            var m = batch.Messages;
            var delay = TimeSpan.FromMinutes(1);
            batch.SuccessfullyReceived([m[0]]);
            batch.SuccessfullyReceived([m[1].Id.MessageIdentifier]);
            batch.MoveTo("test", [m[2]]);
            batch.MoveToDeadLetter([m[3]]);
            batch.MoveToDeadLetter([m[4].Id.MessageIdentifier]);
            batch.ReceiveLater([m[5]], delay);
            batch.ReceiveLater([m[6].Id.MessageIdentifier], DateTimeOffset.UtcNow + delay);
            // Applies to the messages without an outcome yet
            batch.SuccessfullyReceived();
            batch.CommitChanges();

            MessageId[] expected = [m[0].Id, m[1].Id, m[2].Id, m[7].Id, m[8].Id];
            await WaitForTrimAsync(ctx, m[8].Id, token);
            ctx.Replication.TrimRequestsSnapshot().SelectMany(r => r.MessageIds).ShouldBe(expected, ignoreOrder: true);
        });
    }

    [Fact]
    public async Task replica_trim_retries_after_a_missing_acknowledgment_or_an_unexpected_error()
    {
        await TrimScenarioAsync(async (ctx, owned, token) =>
        {
            var attempts = 0;
            ctx.Replication.TrimHandler = () => Interlocked.Increment(ref attempts) switch
            {
                1 => Task.FromResult(false),
                2 => throw new InvalidOperationException("unexpected"),
                _ => Task.FromResult(true)
            };
            ctx.Clustered.EnqueueToPartition(NewMessage(QueueName), owned[0]);
            var id = await ConsumeAsync(ctx, owned[0], token);

            await WaitUntilAsync(() => Volatile.Read(ref attempts) >= 3, token);
            await DeterministicDelayAsync(200, token);

            // Acknowledged on the third attempt, so it is not sent again
            ctx.Replication.TrimRequestsSnapshot().Length.ShouldBe(3);
            ctx.Replication.TrimRequestsSnapshot().ShouldAllBe(r => r.MessageIds.Single() == id);
        });
    }

    [Fact]
    public async Task replica_trim_is_disabled_with_zero_interval()
    {
        await TrimScenarioAsync(async (ctx, owned, token) =>
        {
            ctx.Clustered.EnqueueToPartition(NewMessage(QueueName), owned[0]);
            await ConsumeAsync(ctx, owned[0], token);

            await DeterministicDelayAsync(200, token);
            ctx.Replication.TrimRequestsSnapshot().ShouldBeEmpty();
        }, interval: TimeSpan.Zero);
    }

    [Fact]
    public async Task replication_protocol_without_an_ownership_view_refuses_trims()
    {
        await ReplicationScenarioAsync(async (store, primary, replicaEndpoint, token) =>
        {
            var message = NewMessage(PartitionQueue(0));
            store.StoreIncoming(message);

            (await primary.TrimReplicaAsync(replicaEndpoint, PartitionQueue(0), [message.Id], token)).ShouldBeFalse();

            store.PersistedIncoming(PartitionQueue(0)).ShouldHaveSingleItem().Id.ShouldBe(message.Id);
        });
    }

    [Theory]
    [InlineData(null, true)]
    [InlineData("a-secret-for-this-cluster", false)]
    public async Task start_cluster_warns_when_peers_are_not_authenticated(string? secret, bool expectWarning)
    {
        await ClusterScenarioAsync(ctx =>
        {
            ctx.Clustered.StartCluster();

            ctx.Logger.ErrorMessages.Any(m => m.Contains(nameof(ClusterConfiguration.SharedSecret))).ShouldBe(expectWarning);
            ctx.Clustered.Dispose();
        }, configure: c => c.SharedSecret = secret);
    }

    [Fact]
    public async Task replication_protocol_rejects_trim_outside_partition_queues()
    {
        await ReplicationScenarioAsync(async (store, primary, replicaEndpoint, token) =>
        {
            var message = NewMessage(QueueName);
            store.StoreIncoming(message);

            (await primary.TrimReplicaAsync(replicaEndpoint, QueueName, [message.Id], token)).ShouldBeFalse();

            store.PersistedIncoming(QueueName).ShouldHaveSingleItem().Id.ShouldBe(message.Id);
        });
    }

    [Fact]
    public async Task replication_protocol_rejects_names_that_only_parse_like_a_partition_queue()
    {
        await ReplicationScenarioAsync(async (store, primary, replicaEndpoint, token) =>
        {
            var lookalike = PartitionQueue(0).Replace("-0", "-00");
            store.CreateQueue(lookalike);
            var message = NewMessage(lookalike);
            store.StoreIncoming(message);

            (await primary.TrimReplicaAsync(replicaEndpoint, lookalike, [message.Id], token)).ShouldBeFalse();
            (await primary.SyncPartitionAsync(replicaEndpoint, lookalike, null, token)).ShouldBeEmpty();
            (await primary.ReplicateAsync(replicaEndpoint, lookalike, [NewMessage(lookalike)], epoch: 1, token)).ShouldBeFalse();

            store.PersistedIncoming(lookalike).ShouldHaveSingleItem().Id.ShouldBe(message.Id);
        });
    }

    [Fact]
    public async Task replication_protocol_trim_fails_when_replica_is_unreachable()
    {
        await ReplicationScenarioAsync(async (_, primary, _, token) =>
        {
            var unreachable = new IPEndPoint(IPAddress.Loopback, GetFreePort());
            (await primary.TrimReplicaAsync(unreachable, PartitionQueue(0), [MessageId.GenerateRandom()], token)).ShouldBeFalse();
        });
    }

    private static string PartitionQueue(int partition) => PartitionConstants.FormatPartitionQueueName(QueueName, partition);

    private Task TrimScenarioAsync(Func<ClusterScenario, int[], CancellationToken, Task> scenario,
        TimeSpan? interval = null, TimeSpan? gracePeriod = null) =>
        ClusterScenarioAsync(async (ctx, token) =>
        {
            ctx.Clustered.StartCluster();
            try
            {
                await scenario(ctx, ctx.PartitionsWhere(a => a.PrimaryNodeId == ctx.Local.NodeId), token);
            }
            finally
            {
                // Stops the trim loop before the store goes away
                await ctx.Clustered.DisposeAsync();
            }
        }, configure: c =>
        {
            c.ReplicaTrimInterval = interval ?? TimeSpan.FromMilliseconds(50);
            c.ReplicaTrimGracePeriod = gracePeriod ?? TimeSpan.FromMilliseconds(100);
        });

    private static async Task<IMessageContext> ReceiveOneAsync(ClusterScenario ctx, int partition, CancellationToken token)
    {
        await foreach (var context in ctx.Clustered.ReceiveFromPartition(QueueName, partition, 20, token))
            return context;
        throw new InvalidOperationException("No message received.");
    }

    private static async Task<MessageId> ConsumeAsync(ClusterScenario ctx, int partition, CancellationToken token)
    {
        var context = await ReceiveOneAsync(ctx, partition, token);
        context.QueueContext.SuccessfullyReceived();
        context.QueueContext.CommitChanges();
        return context.Message.Id;
    }

    private static Task WaitForTrimAsync(ClusterScenario ctx, MessageId id, CancellationToken token) =>
        WaitUntilAsync(() => ctx.Replication.TrimRequestsSnapshot().Any(r => r.MessageIds.Contains(id)), token);

    private static async Task WaitUntilAsync(Func<bool> condition, CancellationToken token)
    {
        while (!condition())
            await DeterministicDelayAsync(20, token);
    }

    private async Task ReplicationScenarioAsync(
        Func<LmdbMessageStore, TcpReplicationProtocol, IPEndPoint, CancellationToken, Task> scenario,
        int maxPayloadBytes = ClusterConfiguration.DefaultMaxPayloadBytes)
    {
        using var replicaEnv = LightningEnvironment();
        using var replicaStore = new LmdbMessageStore(replicaEnv, new MessageSerializer());
        replicaStore.CreateQueue(QueueName);
        replicaStore.CreateQueue(PartitionConstants.FormatPartitionQueueName(QueueName, 0));
        replicaStore.CreateQueue(PartitionConstants.FormatPartitionQueueName(QueueName, 1));

        var replicaEndpoint = new IPEndPoint(IPAddress.Loopback, GetFreePort());
        await using var replica = new TcpReplicationProtocol(replicaStore, replicaEndpoint,
            new RecordingLogger<TcpReplicationProtocol>(OutputWriter, LogLevel.Information), maxPayloadBytes);
        await using var primary = new TcpReplicationProtocol(replicaStore, new IPEndPoint(IPAddress.Loopback, 0),
            new RecordingLogger<TcpReplicationProtocol>(OutputWriter, LogLevel.Information));

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var listening = replica.StartListeningAsync(cts.Token);

        await scenario(replicaStore, primary, replicaEndpoint, cts.Token);

        await cts.CancelAsync();
        await listening;
    }

    private static int GetFreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }

    private Task ClusterScenarioAsync(Action<ClusterScenario> scenario, int nodeCount = 2,
        Action<ClusterConfiguration>? configure = null) =>
        ClusterScenarioAsync((ctx, _) =>
        {
            scenario(ctx);
            return Task.CompletedTask;
        }, nodeCount, configure);

    private async Task ClusterScenarioAsync(Func<ClusterScenario, CancellationToken, Task> scenario, int nodeCount = 2,
        Action<ClusterConfiguration>? configure = null, Guid[]? nodeIds = null)
    {
        await QueueScenarioAsync(config => config.WithDeadLetterQueue(), async (queue, token) =>
        {
            var partitioned = new PartitionedQueue(queue, new HashPartitionStrategy());
            var local = NewNode(5000, nodeIds?[0]);
            var remotes = Enumerable.Range(1, nodeCount - 1).Select(i => NewNode(5000 + i * 10, nodeIds?[i])).ToList();
            var coordinator = new FakeClusterCoordinator(local, remotes);
            var config = new ClusterConfiguration { NodeId = local.NodeId };
            configure?.Invoke(config);
            var assignment = new PartitionAssignmentTable(
                new RecordingLogger<PartitionAssignmentTable>(OutputWriter, LogLevel.Information), config.ReplicationFactor);
            var replication = new RecordingReplicationProtocol();

            var logger = new RecordingLogger<ClusteredPartitionedQueueDecorator>(OutputWriter, LogLevel.Information);
            var clustered = new ClusteredPartitionedQueueDecorator(partitioned, coordinator, assignment, replication, config, logger);
            clustered.CreatePartitionedQueue(QueueName, PartitionCount);

            await scenario(new ClusterScenario(queue, partitioned, clustered, assignment, replication, coordinator, config, local, remotes, logger), token);
        }, TimeSpan.FromSeconds(5));
    }

    private static NodeInfo NewNode(int port, Guid? nodeId = null) => new()
    {
        NodeId = nodeId ?? Guid.NewGuid(),
        QueueEndpoint = new IPEndPoint(IPAddress.Loopback, port),
        GossipEndpoint = new IPEndPoint(IPAddress.Loopback, port + 1),
        State = NodeState.Active
    };

    private sealed record ClusterScenario(
        IQueue Queue,
        PartitionedQueue Partitioned,
        ClusteredPartitionedQueueDecorator Clustered,
        IPartitionAssignment Assignment,
        RecordingReplicationProtocol Replication,
        FakeClusterCoordinator Coordinator,
        ClusterConfiguration Config,
        NodeInfo Local,
        List<NodeInfo> Remotes,
        RecordingLogger Logger)
    {
        public NodeInfo NodeById(Guid nodeId) => Coordinator.GetMembers().Single(n => n.NodeId == nodeId);

        public void JoinSecondNode() =>
            Coordinator.Raise(ClusterMembershipChangeType.NodeJoined, AddRemote(OrderedNodeIds[1]));

        public NodeInfo AddRemote(Guid? nodeId = null)
        {
            var node = NewNode(6000 + Remotes.Count * 10, nodeId);
            Remotes.Add(node);
            Coordinator.Add(node);
            return node;
        }

        public int[] PartitionsWhere(Func<PartitionReplica, bool> predicate)
        {
            var partitions = Assignment.GetAssignments(QueueName)
                .Where(predicate)
                .Select(a => a.PartitionIndex)
                .ToArray();
            partitions.ShouldNotBeEmpty("expected the assignment to contain a matching partition");
            return partitions;
        }
    }

    private sealed class FakeClusterCoordinator(NodeInfo local, IEnumerable<NodeInfo> others) : IClusterCoordinator
    {
        private readonly List<NodeInfo> _members = [local, .. others];

        public int JoinCalls { get; private set; }
        public NodeInfo LocalNode => local;
        public IReadOnlyList<NodeInfo> GetMembers() => _members;
        public IReadOnlyList<NodeInfo> GetActiveMembers() => _members.Where(m => m.State == NodeState.Active).ToList();

        public Task JoinAsync(CancellationToken cancellationToken = default)
        {
            JoinCalls++;
            return Task.CompletedTask;
        }

        public Task LeaveAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;
        public event EventHandler<ClusterMembershipChangedEventArgs>? MembershipChanged;
        public void Add(NodeInfo node) => _members.Add(node);

        public void Raise(ClusterMembershipChangeType changeType, NodeInfo node) =>
            MembershipChanged?.Invoke(this, new ClusterMembershipChangedEventArgs { ChangeType = changeType, Node = node });

        public void Dispose() { }
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class RecordingReplicationProtocol : IReplicationProtocol
    {
        public List<(IPEndPoint Endpoint, string QueueName, IReadOnlyList<Message> Messages, long Epoch)> Calls { get; } = [];
        public List<(IPEndPoint Endpoint, string QueueName, MessageId? AfterMessageId)> SyncRequests { get; } = [];
        public Func<string, MessageId?, IReadOnlyList<Message>>? SyncHandler { get; set; }
        public Func<string, MessageId?, Task<IReadOnlyList<Message>>>? AsyncSyncHandler { get; set; }
        public Func<Task<bool>>? TrimHandler { get; set; }
        private readonly List<(IPEndPoint Endpoint, string QueueName, IReadOnlyList<MessageId> MessageIds)> _trimRequests = [];
        public bool Acknowledge { get; set; } = true;
        public int ListenCalls { get; private set; }
        public Exception? ListenFailure { get; set; }

        public Task<bool> ReplicateAsync(IPEndPoint replicaEndpoint, string queueName, IReadOnlyList<Message> messages,
            long epoch, CancellationToken cancellationToken = default)
        {
            lock (Calls)
                Calls.Add((replicaEndpoint, queueName, messages, epoch));
            return Task.FromResult(Acknowledge);
        }

        public Task<IReadOnlyList<Message>> SyncPartitionAsync(IPEndPoint sourceEndpoint, string queueName,
            MessageId? afterMessageId, CancellationToken cancellationToken = default)
        {
            lock (SyncRequests)
                SyncRequests.Add((sourceEndpoint, queueName, afterMessageId));
            if (AsyncSyncHandler != null)
                return AsyncSyncHandler(queueName, afterMessageId);
            try
            {
                return Task.FromResult(SyncHandler?.Invoke(queueName, afterMessageId) ?? []);
            }
            catch (Exception ex)
            {
                return Task.FromException<IReadOnlyList<Message>>(ex);
            }
        }

        public Task<bool> TrimReplicaAsync(IPEndPoint replicaEndpoint, string queueName, IReadOnlyList<MessageId> messageIds,
            CancellationToken cancellationToken = default)
        {
            lock (_trimRequests)
                _trimRequests.Add((replicaEndpoint, queueName, messageIds));
            return TrimHandler?.Invoke() ?? Task.FromResult(true);
        }

        public (IPEndPoint Endpoint, string QueueName, IReadOnlyList<Message> Messages, long Epoch)[] CallsSnapshot()
        {
            lock (Calls)
                return [.. Calls];
        }

        public (IPEndPoint Endpoint, string QueueName, IReadOnlyList<MessageId> MessageIds)[] TrimRequestsSnapshot()
        {
            lock (_trimRequests)
                return [.. _trimRequests];
        }

        public Task StartListeningAsync(CancellationToken cancellationToken = default)
        {
            ListenCalls++;
            return ListenFailure != null ? Task.FromException(ListenFailure) : Task.CompletedTask;
        }

        public void Dispose() { }
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }
}

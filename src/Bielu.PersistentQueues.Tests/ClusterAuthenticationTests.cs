using System;
using System.Buffers.Binary;
using System.Collections.Generic;
using System.Linq;
using System.Net;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Bielu.PersistentQueues.Cluster;
using Bielu.PersistentQueues.Logging;
using Bielu.PersistentQueues.Partitioning;
using Bielu.PersistentQueues.Serialization;
using Bielu.PersistentQueues.Storage.LMDB;
using Microsoft.Extensions.Logging;
using Shouldly;
using Xunit;
using Xunit.Abstractions;

namespace Bielu.PersistentQueues.Tests;

public class ClusterAuthenticationTests(ITestOutputHelper output) : TestBase(output)
{
    private const string QueueName = "orders";
    private const string Secret = "cluster-secret-for-tests";

    [Fact]
    public async Task authenticated_replication_accepts_peers_with_the_same_secret()
    {
        await AuthenticatedReplicationScenarioAsync(async ctx =>
        {
            var client = ctx.Client(Secret, ctx.PrimaryNodeId);
            var message = NewMessage(ctx.PartitionQueueName);

            (await client.ReplicateAsync(ctx.ReplicaEndpoint, ctx.PartitionQueueName, [message], epoch: 1, ctx.Token)).ShouldBeTrue();

            ctx.Store.PersistedIncoming(ctx.PartitionQueueName).ShouldHaveSingleItem().Id.ShouldBe(message.Id);
            (await client.SyncPartitionAsync(ctx.ReplicaEndpoint, ctx.PartitionQueueName, null, ctx.Token))
                .ShouldHaveSingleItem().Id.ShouldBe(message.Id);
        });
    }

    [Theory]
    [InlineData(null)]
    [InlineData("a-different-cluster-secret")]
    public async Task authenticated_replication_rejects_unsigned_or_wrongly_signed_requests(string? clientSecret)
    {
        await AuthenticatedReplicationScenarioAsync(async ctx =>
        {
            var client = ctx.Client(clientSecret, ctx.PrimaryNodeId);
            var message = NewMessage(ctx.PartitionQueueName);

            (await client.ReplicateAsync(ctx.ReplicaEndpoint, ctx.PartitionQueueName, [message], epoch: 1, ctx.Token)).ShouldBeFalse();
            await Should.ThrowAsync<ClusterReplicationException>(() =>
                client.SyncPartitionAsync(ctx.ReplicaEndpoint, ctx.PartitionQueueName, null, ctx.Token));
            ctx.Store.PersistedIncoming(ctx.PartitionQueueName).ShouldBeEmpty();

            // Claiming to be the primary is not enough to delete a replica copy
            ctx.Store.StoreIncoming(message);
            (await client.TrimReplicaAsync(ctx.ReplicaEndpoint, ctx.PartitionQueueName, [message.Id], ctx.Token)).ShouldBeFalse();
            ctx.Store.PersistedIncoming(ctx.PartitionQueueName).ShouldHaveSingleItem().Id.ShouldBe(message.Id);
        });
    }

    [Fact]
    public async Task authenticated_replication_only_accepts_trims_from_the_partition_primary()
    {
        await AuthenticatedReplicationScenarioAsync(async ctx =>
        {
            var message = NewMessage(ctx.PartitionQueueName);
            ctx.Store.StoreIncoming(message);

            var stranger = ctx.Client(Secret, Guid.NewGuid());
            (await stranger.TrimReplicaAsync(ctx.ReplicaEndpoint, ctx.PartitionQueueName, [message.Id], ctx.Token)).ShouldBeFalse();
            ctx.Store.PersistedIncoming(ctx.PartitionQueueName).ShouldHaveSingleItem();

            // The replica itself is not the primary of the partition either
            var self = ctx.Client(Secret, ctx.ReplicaNodeId);
            (await self.TrimReplicaAsync(ctx.ReplicaEndpoint, ctx.PartitionQueueName, [message.Id], ctx.Token)).ShouldBeFalse();

            // The primary can, and only the requested messages are removed
            var retained = NewMessage(ctx.PartitionQueueName);
            ctx.Store.StoreIncoming(retained);
            var primary = ctx.Client(Secret, ctx.PrimaryNodeId);
            (await primary.TrimReplicaAsync(ctx.ReplicaEndpoint, ctx.PartitionQueueName,
                [message.Id, MessageId.GenerateRandom()], ctx.Token)).ShouldBeTrue();
            ctx.Store.PersistedIncoming(ctx.PartitionQueueName).ShouldHaveSingleItem().Id.ShouldBe(retained.Id);
        });
    }

    [Fact]
    public async Task authenticated_replication_rejects_signed_frames_outside_the_clock_skew()
    {
        await AuthenticatedReplicationScenarioAsync(async ctx =>
        {
            var request = Encoding.UTF8.GetBytes(
                $$"""{"Type":2,"QueueName":"{{ctx.PartitionQueueName}}"}""");

            // A fresh frame signed the documented way gets a response
            var fresh = await SendRawFrameAsync(ctx, Sign(Secret, request, DateTimeOffset.UtcNow));
            fresh.ShouldBeGreaterThan(0);

            // A replayed frame from ten minutes ago is dropped without a response
            var stale = await SendRawFrameAsync(ctx, Sign(Secret, request, DateTimeOffset.UtcNow.AddMinutes(-10)));
            stale.ShouldBe(0);
        });
    }

    [Fact]
    public async Task gossip_only_merges_members_that_share_the_secret()
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var seedPort = GetFreePort();
        var seedEndpoint = new IPEndPoint(IPAddress.Loopback, seedPort);

        using var seed = NewCoordinator(seedPort, Secret);
        using var member = NewCoordinator(GetFreePort(), Secret, seedEndpoint);
        using var outsider = NewCoordinator(GetFreePort(), "a-different-cluster-secret", seedEndpoint);

        await seed.JoinAsync(cts.Token);
        await member.JoinAsync(cts.Token);
        await outsider.JoinAsync(cts.Token);

        SpinWait.SpinUntil(() => seed.GetMembers().Any(m => m.NodeId == member.LocalNode.NodeId) &&
                                 member.GetMembers().Any(m => m.NodeId == seed.LocalNode.NodeId),
            TimeSpan.FromSeconds(5)).ShouldBeTrue();

        // Give the outsider a few heartbeats to try
        await Task.Delay(500, cts.Token);
        seed.GetMembers().ShouldNotContain(m => m.NodeId == outsider.LocalNode.NodeId);
        member.GetMembers().ShouldNotContain(m => m.NodeId == outsider.LocalNode.NodeId);
        outsider.GetMembers().ShouldHaveSingleItem();

        await cts.CancelAsync();
    }

    [Fact]
    public void validate_rejects_short_shared_secret()
    {
        Should.Throw<ArgumentException>(new ClusterConfiguration { SharedSecret = "short" }.Validate)
            .ParamName.ShouldBe(nameof(ClusterConfiguration.SharedSecret));
        Should.NotThrow(new ClusterConfiguration { SharedSecret = Secret }.Validate);
    }

    [Theory]
    [InlineData("")]
    [InlineData("short")]
    public void constructors_reject_an_empty_or_short_shared_secret(string secret)
    {
        using var env = LightningEnvironment();
        using var store = new LmdbMessageStore(env, new MessageSerializer());
        var config = new ClusterConfiguration { SharedSecret = secret };
        var endpoint = new IPEndPoint(IPAddress.Loopback, 5000);
        var assignment = new PartitionAssignmentTable(
            new RecordingLogger<PartitionAssignmentTable>(OutputWriter, LogLevel.Information), replicationFactor: 2);

        Should.Throw<ArgumentException>(() => new TcpReplicationProtocol(store, endpoint, config, assignment,
                new RecordingLogger<TcpReplicationProtocol>(OutputWriter, LogLevel.Information)))
            .ParamName.ShouldBe(nameof(ClusterConfiguration.SharedSecret));
        Should.Throw<ArgumentException>(() => new GossipClusterCoordinator(config, endpoint,
                new RecordingLogger<GossipClusterCoordinator>(OutputWriter, LogLevel.Information)))
            .ParamName.ShouldBe(nameof(ClusterConfiguration.SharedSecret));
    }

    [Fact]
    public async Task authenticated_replication_works_with_the_largest_payload_limit()
    {
        await AuthenticatedReplicationScenarioAsync(async ctx =>
        {
            var client = ctx.Client(Secret, ctx.PrimaryNodeId);
            var message = NewMessage(ctx.PartitionQueueName);

            (await client.ReplicateAsync(ctx.ReplicaEndpoint, ctx.PartitionQueueName, [message], epoch: 1, ctx.Token)).ShouldBeTrue();
            (await client.SyncPartitionAsync(ctx.ReplicaEndpoint, ctx.PartitionQueueName, null, ctx.Token))
                .ShouldHaveSingleItem().Id.ShouldBe(message.Id);
        }, maxPayloadBytes: int.MaxValue);
    }

    [Theory]
    [InlineData(0, true)]
    [InlineData(-1, false)]
    public async Task gossip_payload_limit_does_not_count_the_signature(int limitOffset, bool accepted)
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var nodeId = Guid.NewGuid();
        var payload = Encoding.UTF8.GetBytes(
            $$"""{"SenderId":"{{nodeId}}","Members":[{"NodeId":"{{nodeId}}","QueueEndpointAddress":"127.0.0.1","QueueEndpointPort":5000,"GossipEndpointAddress":"127.0.0.1","GossipEndpointPort":5001,"State":{{(int)NodeState.Active}},"LastSeen":"{{DateTime.UtcNow:O}}","Generation":1}]}""");
        var port = GetFreePort();
        var logger = new RecordingLogger<GossipClusterCoordinator>(OutputWriter, LogLevel.Information);
        using var coordinator = new GossipClusterCoordinator(
            new ClusterConfiguration { SharedSecret = Secret, GossipPortOffset = 0, MaxPayloadBytes = payload.Length + limitOffset },
            new IPEndPoint(IPAddress.Loopback, port), logger);
        await coordinator.JoinAsync(cts.Token);

        using (var client = new TcpClient())
        {
            await client.ConnectAsync(IPAddress.Loopback, port, cts.Token);
            await client.GetStream().WriteAsync(Sign(Secret, payload, DateTimeOffset.UtcNow, channel: 1), cts.Token);
        }

        SpinWait.SpinUntil(() => coordinator.GetMembers().Any(m => m.NodeId == nodeId),
            accepted ? TimeSpan.FromSeconds(5) : TimeSpan.FromMilliseconds(500)).ShouldBe(accepted);
        await cts.CancelAsync();
    }

    [Fact]
    public async Task replication_requests_name_the_sender_only_for_trims()
    {
        await AuthenticatedReplicationScenarioAsync(async ctx =>
        {
            var client = ctx.Client(null, ctx.PrimaryNodeId);
            var message = NewMessage(ctx.PartitionQueueName);

            var write = await CaptureRequestAsync(ctx,
                endpoint => client.ReplicateAsync(endpoint, ctx.PartitionQueueName, [message], epoch: 1, ctx.Token));
            var trim = await CaptureRequestAsync(ctx,
                endpoint => client.TrimReplicaAsync(endpoint, ctx.PartitionQueueName, [message.Id], ctx.Token));

            write.ShouldNotContain("SenderNodeId");
            trim.ShouldContain($"\"SenderNodeId\":\"{ctx.PrimaryNodeId}\"");
        });
    }

    private static async Task<string> CaptureRequestAsync(AuthenticatedReplication ctx, Func<IPEndPoint, Task<bool>> send)
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var sending = send((IPEndPoint)listener.LocalEndpoint);
        using var client = await listener.AcceptTcpClientAsync(ctx.Token);
        var stream = client.GetStream();
        var length = new byte[4];
        await stream.ReadExactlyAsync(length, ctx.Token);
        var frame = new byte[BitConverter.ToInt32(length)];
        await stream.ReadExactlyAsync(frame, ctx.Token);
        await stream.WriteAsync(new byte[] { 1 }, ctx.Token);
        (await sending).ShouldBeTrue();
        return Encoding.UTF8.GetString(frame);
    }

    private GossipClusterCoordinator NewCoordinator(int port, string secret, params IPEndPoint[] seeds)
    {
        var config = new ClusterConfiguration
        {
            SharedSecret = secret,
            GossipPortOffset = 0,
            HeartbeatInterval = TimeSpan.FromMilliseconds(100),
            SeedNodes = [.. seeds]
        };
        return new GossipClusterCoordinator(config, new IPEndPoint(IPAddress.Loopback, port),
            new RecordingLogger<GossipClusterCoordinator>(OutputWriter, LogLevel.Information));
    }

    private const byte ReplicationRequestChannel = 2;

    private static byte[] Sign(string secret, byte[] payload, DateTimeOffset sentAt, byte channel = ReplicationRequestChannel)
    {
        var frame = new byte[payload.Length + sizeof(long) + HMACSHA256.HashSizeInBytes];
        payload.CopyTo(frame, 0);
        BinaryPrimitives.WriteInt64LittleEndian(frame.AsSpan(payload.Length), sentAt.ToUnixTimeMilliseconds());
        var mac = HMACSHA256.HashData(Encoding.UTF8.GetBytes(secret),
            (byte[])[channel, .. frame.AsSpan(0, payload.Length + sizeof(long))]);
        mac.CopyTo(frame, payload.Length + sizeof(long));
        return frame;
    }

    private static async Task<int> SendRawFrameAsync(AuthenticatedReplication ctx, byte[] frame)
    {
        using var client = new TcpClient();
        await client.ConnectAsync(ctx.ReplicaEndpoint, ctx.Token);
        var stream = client.GetStream();
        await stream.WriteAsync(BitConverter.GetBytes(frame.Length), ctx.Token);
        await stream.WriteAsync(frame, ctx.Token);

        var buffer = new byte[4];
        return await stream.ReadAsync(buffer, ctx.Token);
    }

    private async Task AuthenticatedReplicationScenarioAsync(Func<AuthenticatedReplication, Task> scenario,
        int maxPayloadBytes = ClusterConfiguration.DefaultMaxPayloadBytes)
    {
        using var env = LightningEnvironment();
        using var store = new LmdbMessageStore(env, new MessageSerializer());
        store.CreateQueue(QueueName);
        store.CreateQueue(PartitionConstants.FormatPartitionQueueName(QueueName, 0));
        store.CreateQueue(PartitionConstants.FormatPartitionQueueName(QueueName, 1));

        var primaryNode = NewNode();
        var replicaNode = NewNode();
        var assignment = new PartitionAssignmentTable(
            new RecordingLogger<PartitionAssignmentTable>(OutputWriter, LogLevel.Information), replicationFactor: 2);
        assignment.AssignPartitions(QueueName, 2, [primaryNode, replicaNode]);
        var partition = assignment.GetAssignments(QueueName).First(a => a.PrimaryNodeId == primaryNode.NodeId);

        var replicaEndpoint = new IPEndPoint(IPAddress.Loopback, GetFreePort());
        await using var replica = new TcpReplicationProtocol(store, replicaEndpoint,
            new ClusterConfiguration { NodeId = replicaNode.NodeId, SharedSecret = Secret, MaxPayloadBytes = maxPayloadBytes }, assignment,
            new RecordingLogger<TcpReplicationProtocol>(OutputWriter, LogLevel.Information));

        var clients = new List<TcpReplicationProtocol>();
        TcpReplicationProtocol Client(string? secret, Guid nodeId)
        {
            var client = new TcpReplicationProtocol(store, new IPEndPoint(IPAddress.Loopback, 0),
                new ClusterConfiguration { NodeId = nodeId, SharedSecret = secret, MaxPayloadBytes = maxPayloadBytes }, assignment,
                new RecordingLogger<TcpReplicationProtocol>(OutputWriter, LogLevel.Information));
            clients.Add(client);
            return client;
        }

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var listening = replica.StartListeningAsync(cts.Token);
        try
        {
            await scenario(new AuthenticatedReplication(store, replicaEndpoint, partition.PartitionKey,
                primaryNode.NodeId, replicaNode.NodeId, Client, cts.Token));
        }
        finally
        {
            clients.ForEach(c => c.Dispose());
            await cts.CancelAsync();
            await listening;
        }
    }

    private static NodeInfo NewNode()
    {
        var port = GetFreePort();
        return new NodeInfo
        {
            NodeId = Guid.NewGuid(),
            QueueEndpoint = new IPEndPoint(IPAddress.Loopback, port),
            GossipEndpoint = new IPEndPoint(IPAddress.Loopback, port + 1),
            State = NodeState.Active
        };
    }

    private static int GetFreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }

    private sealed record AuthenticatedReplication(
        LmdbMessageStore Store,
        IPEndPoint ReplicaEndpoint,
        string PartitionQueueName,
        Guid PrimaryNodeId,
        Guid ReplicaNodeId,
        Func<string?, Guid, TcpReplicationProtocol> Client,
        CancellationToken Token);
}

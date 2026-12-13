using System;
using System.Diagnostics;
using System.Net;
using System.Threading;
using System.Threading.Tasks;
using StackExchange.Redis.Server;
using Xunit;

namespace StackExchange.Redis.Tests;

/// <summary>
/// Publish follows the command's routing flags independently of any subscription on the channel (#3357, #3358).
/// </summary>
[RunPerProtocol]
public class PublishRoutingUnitTests(ITestOutputHelper log)
{
    private sealed class RecordingServer : InProcessTestServer
    {
        public EndPoint Replica { get; }
        private object? _lastPublishNode;

        public RecordingServer(ITestOutputHelper log) : base(log)
        {
            Replica = AddEmptyNode();
            SetReplicaOf(Replica, DefaultEndPoint);
        }

        protected override TypedRedisValue Publish(RedisClient client, in RedisRequest request)
        {
            Volatile.Write(ref _lastPublishNode, client.Node);
            return base.Publish(client, request);
        }

        public bool LastPublishWasOn(EndPoint endpoint)
            => TryGetNode(endpoint, out var node) && ReferenceEquals(Volatile.Read(ref _lastPublishNode), node);

        // the replica is promoted, and the old primary follows it; nothing is announced and no connection drops
        public void SwapRoles()
        {
            SetReplicaOf(Replica, null!);
            SetReplicaOf(DefaultEndPoint, Replica);
        }
    }

    private static async Task<ConnectionMultiplexer> ConnectAndSubscribeAsync(RecordingServer server, RedisChannel channel, CommandFlags subscribeFlags)
    {
        var conn = await server.ConnectAsync();
        Assert.False(conn.GetServer(server.DefaultEndPoint).IsReplica);
        Assert.True(conn.GetServer(server.Replica).IsReplica);

        await conn.GetSubscriber().SubscribeAsync(channel, static (_, _) => { }, subscribeFlags);
        Assert.Equal(server.DefaultEndPoint, conn.GetSubscriber().SubscribedEndpoint(channel));
        return conn;
    }

    private static async Task SwapRolesAndWaitForClientAsync(RecordingServer server, ConnectionMultiplexer conn)
    {
        server.SwapRoles();

        // ConfigureAsync is a no-op (returning false) while another reconfigure is in flight, so keep asking
        var timer = Stopwatch.StartNew();
        while (!(conn.GetServer(server.DefaultEndPoint).IsReplica && !conn.GetServer(server.Replica).IsReplica))
        {
            if (timer.Elapsed > TimeSpan.FromSeconds(10)) Assert.Fail("the client did not see the role change");
            await conn.ConfigureAsync();
            await Task.Delay(50);
        }
    }

    [Theory]
    [InlineData(false, CommandFlags.None)]
    [InlineData(true, CommandFlags.None)]
    [InlineData(false, CommandFlags.DemandMaster)]
    [InlineData(true, CommandFlags.DemandMaster)]
    public async Task PublishFollowsTheNewPrimary(bool viaDatabase, CommandFlags flags)
    {
        using var server = new RecordingServer(log);
        var channel = RedisChannel.Literal(nameof(PublishFollowsTheNewPrimary));
        await using var conn = await ConnectAndSubscribeAsync(server, channel, CommandFlags.DemandMaster);

        await SwapRolesAndWaitForClientAsync(server, conn);
        Assert.Equal(server.DefaultEndPoint, conn.GetSubscriber().SubscribedEndpoint(channel));

        if (viaDatabase)
        {
            await conn.GetDatabase().PublishAsync(channel, "async", flags);
            Assert.True(server.LastPublishWasOn(server.Replica));
            conn.GetDatabase().Publish(channel, "sync", flags);
        }
        else
        {
            await conn.GetSubscriber().PublishAsync(channel, "async", flags);
            Assert.True(server.LastPublishWasOn(server.Replica));
            conn.GetSubscriber().Publish(channel, "sync", flags);
        }
        Assert.True(server.LastPublishWasOn(server.Replica));
        Assert.Equal(server.DefaultEndPoint, conn.GetSubscriber().SubscribedEndpoint(channel));
    }

    [Theory]
    [InlineData(CommandFlags.PreferReplica)]
    [InlineData(CommandFlags.DemandReplica)]
    public async Task ReplicaPublishDoesNotUseAPrimarySubscription(CommandFlags flags)
    {
        using var server = new RecordingServer(log);
        var channel = RedisChannel.Literal(nameof(ReplicaPublishDoesNotUseAPrimarySubscription));
        await using var conn = await ConnectAndSubscribeAsync(server, channel, CommandFlags.DemandMaster);

        await conn.GetSubscriber().PublishAsync(channel, "replica", flags);
        Assert.True(server.LastPublishWasOn(server.Replica));
    }

    [Fact]
    public async Task OnlyPreferMasterCanFallBackToAReplica()
    {
        using var server = new RecordingServer(log);
        server.SwapRoles();
        await using var conn = await server.ConnectAsync(defaultOnly: true);
        Assert.True(conn.GetServer(server.DefaultEndPoint).IsReplica);
        var channel = RedisChannel.Literal(nameof(OnlyPreferMasterCanFallBackToAReplica));
        var subscriber = conn.GetSubscriber();
        await subscriber.SubscribeAsync(channel, static (_, _) => { });

        await subscriber.PublishAsync(channel, "default");
        Assert.True(server.LastPublishWasOn(server.DefaultEndPoint));
        await Assert.ThrowsAsync<RedisConnectionException>(() => subscriber.PublishAsync(channel, "primary", CommandFlags.DemandMaster));
    }
}

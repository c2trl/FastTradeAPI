using System.Net;
using System.Net.Sockets;
using MarketDataFeed.Tcp;

namespace MarketDataFeed.Tests.Tcp;

public class TcpConnectorTests : IAsyncLifetime
{
    private readonly TcpListener _listener = new(IPAddress.Loopback, 0);
    private int _listenerPort;

    public async Task InitializeAsync()
    {
        _listener.Start();
        _listenerPort = ((IPEndPoint)_listener.LocalEndpoint).Port;
        await Task.CompletedTask;
    }

    public Task DisposeAsync()
    {
        _listener.Stop();
        return Task.CompletedTask;
    }

    [Fact]
    public async Task ConnectAsync_ToListeningEndpoint_ReturnsConnectedSocket()
    {
        using var connector = new TcpConnector();
        var endpoints = new[] { new DnsEndPoint("localhost", _listenerPort) };

        var result = await connector.ConnectAsync(endpoints, 65536, CancellationToken.None);

        Assert.True(result.Connected);
        Assert.NotNull(result.Socket);
        Assert.True(result.Socket!.Connected);
    }

    [Fact]
    public async Task ConnectAsync_FirstFailsSecondSucceeds_FailoverWorks()
    {
        using var connector = new TcpConnector();
        var endpoints = new[]
        {
            new DnsEndPoint("localhost", 1), // unlikely to be listening
            new DnsEndPoint("localhost", _listenerPort),
        };

        var result = await connector.ConnectAsync(endpoints, 65536, CancellationToken.None);

        Assert.True(result.Connected);
        Assert.Equal(_listenerPort, result.Endpoint.Port);
    }

    [Fact]
    public async Task ConnectAsync_AllEndpointsFail_ReturnsDisconnected()
    {
        using var connector = new TcpConnector();
        var endpoints = new[]
        {
            new DnsEndPoint("localhost", 1),
            new DnsEndPoint("localhost", 2),
        };

        var result = await connector.ConnectAsync(endpoints, 65536, CancellationToken.None);

        Assert.False(result.Connected);
        Assert.Null(result.Socket);
    }

    [Fact]
    public async Task SendAndReceive_Roundtrip_Succeeds()
    {
        using var connector = new TcpConnector();
        var endpoints = new[] { new DnsEndPoint("localhost", _listenerPort) };

        var connectResult = await connector.ConnectAsync(endpoints, 65536, CancellationToken.None);
        Assert.True(connectResult.Connected);

        using var acceptSocket = await _listener.AcceptSocketAsync();

        // Accept the connection from listener side
        var serverTask = Task.Run(async () =>
        {
            var buffer = new byte[256];
            var received = await acceptSocket.ReceiveAsync(buffer, SocketFlags.None);
            // Echo back
            await acceptSocket.SendAsync(buffer.AsMemory(0, received), SocketFlags.None);
        });

        // Client sends data
        var sendData = new byte[] { 0x00, 0x05, (byte)'S', 0x54, 0x01, 0x02, 0x03 };
        await connector.SendAsync(connectResult.Socket!, sendData, CancellationToken.None);

        // Client reads the echo
        var recvBuffer = new byte[256];
        var receivedBytes = await connector.ReceiveAsync(connectResult.Socket!, recvBuffer, CancellationToken.None);

        Assert.Equal(sendData.Length, receivedBytes);
        Assert.Equal(sendData, recvBuffer[..receivedBytes]);

        await serverTask;
    }
}

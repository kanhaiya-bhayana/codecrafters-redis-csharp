using System.Net;
using System.Net.Sockets;
using codecrafters_redis;
using codecrafters_redis.Commands;
using codecrafters_redis.DTOs;
using codecrafters_redis.Networking;
using codecrafters_redis.Replication;

Console.WriteLine("Logs from your program will appear here!");

var serverConfig = new ServerConfiguration();

// Parse port
int port = serverConfig.Port;

int portIndex = Array.IndexOf(args, "--port");

if (portIndex >= 0)
{
    if (portIndex + 1 >= args.Length ||
        !int.TryParse(args[portIndex + 1], out port) ||
        port is < 1 or > 65535)
    {
        Console.WriteLine("Invalid port argument.");
        return;
    }
}

// Parse replica configuration
int replicaIndex = Array.IndexOf(args, "--replicaof");

if (replicaIndex >= 0)
{
    string[] masterDetails = args[(replicaIndex + 1)..]
        .TakeWhile(arg => !arg.StartsWith("--"))
        .SelectMany(arg => arg.Split(
            ' ',
            StringSplitOptions.RemoveEmptyEntries))
        .ToArray();

    if (masterDetails.Length != 2 ||
        !int.TryParse(masterDetails[1], out int masterPort) ||
        masterPort is < 1 or > 65535)
    {
        Console.WriteLine("Invalid --replicaof configuration.");
        return;
    }

    serverConfig.Role = nameof(ServerRole.slave);
    serverConfig.MasterHost = masterDetails[0];
    serverConfig.MasterPort = masterPort;
}
else
{
    serverConfig.Role = nameof(ServerRole.master);
}

// Start TCP server
TcpListener server = new(IPAddress.Any, port);

server.Start();

Console.WriteLine(
    $"Server started on port {port} as {serverConfig.Role}");

// Shared command handler
ReplicationManager replicationManager = new();
var commandHandler = new CommandHandler(replicationManager);

// Connect to master if replica
if (serverConfig.Role == nameof(ServerRole.slave))
{
    _ = Task.Run(async () =>
    {
        try
        {
            await ReplicationHandler.ConnectToMasterAsync(
                serverConfig.MasterHost!,
                serverConfig.MasterPort!.Value,
                port,
                commandHandler,
                serverConfig);
        }
        catch (Exception ex)
        {
            Console.WriteLine(
                $"Replication connection failed: {ex.Message}");
        }
    });
}


// Accept clients
while (true)
{
    var client = server.AcceptSocket();

    _ = Task.Run(() =>
        ClientHandler.Handle(
            client,
            commandHandler,
            serverConfig,
            replicationManager));
}
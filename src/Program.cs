using System.Net;
using System.Net.Sockets;
using codecrafters_redis.Commands;
using codecrafters_redis.DTOs;
using codecrafters_redis.Networking;

Console.WriteLine("Logs from your program will appear here!");

int defaultPort = 6379;

var portIndex = Array.IndexOf(args, "--port");
if (portIndex != -1 && portIndex + 1 < args.Length)
{
    if (!int.TryParse(args[portIndex + 1], out defaultPort))
    {
        Console.WriteLine($"Invalid port number: {args[portIndex + 1]}");
        return;
    }
}

var replicationIndex = Array.IndexOf(args, "--replicaof");
ServerConfiguration serverConfig = new ServerConfiguration();
if (replicationIndex != -1 && replicationIndex< args.Length)
{
    var masterHost = args[replicationIndex + 1].Split(" ");
    
    serverConfig.Role = nameof(ServerRole.slave);

    Console.WriteLine($"Starting server on port {defaultPort} as a replica of {masterHost[0]}:{masterHost[1]}...");
}
else
{
    serverConfig.Role = nameof(ServerRole.master);
    Console.WriteLine($"Starting server on port {defaultPort} as a {serverConfig.Role}...");
}

TcpListener server = new TcpListener(IPAddress.Any, defaultPort);
Console.WriteLine($"Starting server on port {defaultPort}...");
server.Start();

var commandHandler = new CommandHandler();
while (true)
{
    var client = server.AcceptSocket();
    _ = Task.Run(() =>
        ClientHandler.Handle(client, commandHandler, serverConfig));
}
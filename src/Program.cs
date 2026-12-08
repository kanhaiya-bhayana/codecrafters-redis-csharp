using System.Net;
using System.Net.Sockets;
using codecrafters_redis.Commands;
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

TcpListener server = new TcpListener(IPAddress.Any, defaultPort);
Console.WriteLine($"Starting server on port {defaultPort}...");
server.Start();

var commandHandler = new CommandHandler();
while (true)
{
    var client = server.AcceptSocket();
    _ = Task.Run(() =>
        ClientHandler.Handle(client, commandHandler));
}
using System.Collections.Concurrent;
using System.Net.Sockets;

namespace codecrafters_redis.Replication;

public class ReplicationManager
{
    private readonly ConcurrentDictionary<Socket, SemaphoreSlim>
        _replicas = new();
    
    public int ReplicasCount => _replicas.Count;

    public void RegisterReplica(Socket socket)
    {
        _replicas.TryAdd(socket, new SemaphoreSlim(1, 1));
    }

    public async Task PropagateAsync(byte[] command)
    {
        foreach (var (replica, sendLock) in _replicas)
        {
            await sendLock.WaitAsync();

            try
            {
                int sent = 0;

                while (sent < command.Length)
                {
                    int count = await replica.SendAsync(
                        command.AsMemory(sent),
                        SocketFlags.None);

                    if (count == 0)
                        throw new IOException("Replica disconnected.");

                    sent += count;
                }
            }
            catch (Exception ex) when (
                ex is SocketException or
                    IOException or
                    ObjectDisposedException)
            {
                Console.WriteLine($"Replica disconnected: {ex.Message}");

                _replicas.TryRemove(replica, out _);
            }
            finally
            {
                sendLock.Release();
            }
        }
    }

    public void RemoveReplica(Socket socket)
    {
        _replicas.TryRemove(socket, out _);
    }
}
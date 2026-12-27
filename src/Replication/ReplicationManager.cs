using System.Collections.Concurrent;
using System.Net.Sockets;
using codecrafters_redis.Protocol;

namespace codecrafters_redis.Replication;

public class ReplicationManager
{
    private readonly ConcurrentDictionary<Socket, SemaphoreSlim>
        _replicas = new();

    private readonly ConcurrentDictionary<Socket, long>
        _replicaOffsets = new();

    private long _masterReplicationOffset;

    public int ReplicasCount => _replicas.Count;

    public long MasterReplicationOffset =>
        Interlocked.Read(ref _masterReplicationOffset);

    public void RegisterReplica(Socket socket)
    {
        _replicas.TryAdd(socket, new SemaphoreSlim(1, 1));
        _replicaOffsets.TryAdd(socket, 0);
    }

    public async Task PropagateAsync(byte[] command)
    {
        await SendToReplicasAsync(command);
        Interlocked.Add(ref _masterReplicationOffset, command.Length);
    }

    public async Task SendGetAckAsync()
    {
        byte[] getAck = RespCommandEncoder.EncodeCommand(["REPLCONF", "GETACK", "*"]);
        await SendToReplicasAsync(getAck);
    }

    private async Task SendToReplicasAsync(byte[] command)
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
                _replicaOffsets.TryRemove(replica, out _);
            }
            finally
            {
                sendLock.Release();
            }
        }
    }

    public void UpdateReplicaOffset(Socket socket, long offset)
    {
        _replicaOffsets.AddOrUpdate(socket, offset, (_, current) =>
            Math.Max(current, offset));
    }

    public int CountReplicasAtOrAfterOffset(long offset)
    {
        return _replicaOffsets.Count(item => item.Value >= offset);
    }

    public void RemoveReplica(Socket socket)
    {
        _replicas.TryRemove(socket, out _);
        _replicaOffsets.TryRemove(socket, out _);
    }


    public async Task<int> WaitForAcknowledgementsAsync(
        int requiredReplicas,
        int timeoutMilliseconds,
        CancellationToken cancellationToken = default)
    {
        long targetOffset = MasterReplicationOffset;

        await SendGetAckAsync();

        int acknowledged = CountReplicasAtOrAfterOffset(targetOffset);
        if (requiredReplicas <= 0 || acknowledged >= requiredReplicas)
            return acknowledged;

        DateTimeOffset deadline = timeoutMilliseconds <= 0
            ? DateTimeOffset.UtcNow
            : DateTimeOffset.UtcNow.AddMilliseconds(timeoutMilliseconds);

        while (DateTimeOffset.UtcNow < deadline)
        {
            await Task.Delay(10, cancellationToken);

            acknowledged = CountReplicasAtOrAfterOffset(targetOffset);
            if (acknowledged >= requiredReplicas)
                return acknowledged;
        }

        return CountReplicasAtOrAfterOffset(targetOffset);
    }
}
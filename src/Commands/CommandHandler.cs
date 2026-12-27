using System.Collections.Concurrent;
using codecrafters_redis.DTOs;
using codecrafters_redis.Protocol;
using codecrafters_redis.Replication;

namespace codecrafters_redis.Commands;

public class CommandHandler(ReplicationManager replicationManager)
{
    private readonly ConcurrentDictionary<string, IRedisValue> _store = new();
    private readonly ConcurrentDictionary<string, ConcurrentQueue<WaitingClient>> _waitingQueue = new();
    private readonly ConcurrentDictionary<string, ConcurrentQueue<TaskCompletionSource<bool>>> _streamWaiters = new();
    private readonly ConcurrentDictionary<string, long> _keyVersions = new();

    public async Task<string> ExecuteAsync(string request, ClientContext clientContext, ServerConfiguration serverConfig)
    {
        RedisCommand command = RespParser.Parse(request);
        
        if (clientContext.IsInTransaction && !command.Name.Equals("EXEC", StringComparison.CurrentCultureIgnoreCase) &&
            !command.Name.Equals("MULTI", StringComparison.CurrentCultureIgnoreCase) && 
            !command.Name.Equals("DISCARD", StringComparison.CurrentCultureIgnoreCase) &&
            !command.Name.Equals("WATCH", StringComparison.CurrentCultureIgnoreCase)
            )
        {
            clientContext.QueuedCommands.Add(request);
            return RespWriter.SimpleString("QUEUED");
        }

        string response = await ExecuteCommandAsync(command, clientContext, serverConfig);

        if (!serverConfig.IsReplica &&
            IsWriteCommand(command.Name) &&
            !response.StartsWith("-", StringComparison.Ordinal))
        {
            byte[] bytes = RespCommandEncoder.EncodeCommand(
                new[] { command.Name }.Concat(command.Arguments));
            await replicationManager.PropagateAsync(bytes);
        }

        return response;
    }

    private static bool IsWriteCommand(string commandName) =>
        commandName.Equals("PING", StringComparison.OrdinalIgnoreCase) ||
        commandName.Equals("SET", StringComparison.OrdinalIgnoreCase) ||
        commandName.Equals("INCR", StringComparison.OrdinalIgnoreCase) ||
        commandName.Equals("RPUSH", StringComparison.OrdinalIgnoreCase) ||
        commandName.Equals("LPUSH", StringComparison.OrdinalIgnoreCase) ||
        commandName.Equals("LPOP", StringComparison.OrdinalIgnoreCase) ||
        commandName.Equals("XADD", StringComparison.OrdinalIgnoreCase);


    private async Task<string> ExecuteCommandAsync(RedisCommand command, ClientContext clientContext, ServerConfiguration serverConfig)
    {
        switch (command.Name.ToUpper())
        {
            case "PING":
                return RespWriter.SimpleString("PONG");

            case "ECHO":
                string message = command.Arguments[0];
                return RespWriter.BulkString(message);
        
            case "SET":
            {
                DateTimeOffset? expireAt = null;

                if (command.Arguments.Length >= 3)
                {
                    long expiryValue = long.Parse(command.Arguments[3]);

                    expireAt = command.Arguments[2] switch
                    {
                        "PX" => DateTimeOffset.UtcNow.AddMilliseconds(expiryValue),
                        "EX" => DateTimeOffset.UtcNow.AddSeconds(expiryValue),
                        _ => null
                    };
                }

                string key = command.Arguments[0];
                _store[key] = new RedisString(
                    Value: command.Arguments[1],
                    ExpiredAt: expireAt
                );
                MarkKeyModified(key);

                return RespWriter.Ok();
            }

            case "GET":
            {
                if (!_store.TryGetValue(command.Arguments[0], out var entry) || entry is not RedisString redisString)
                    return RespWriter.NullBulkString();

                if (redisString.ExpiredAt is null ||
                    !(DateTimeOffset.UtcNow >= redisString.ExpiredAt)) return RespWriter.BulkString(redisString.Value);
                _store.TryRemove(command.Arguments[0], out _);
                return RespWriter.NullBulkString();
            }

            case "RPUSH":
            {
                var (key, values) = GetKeyAndValues(command);

                int existingLength = _store.TryGetValue(key, out var existingValue) &&
                                     existingValue is RedisList existingList
                    ? existingList.Values.Count
                    : 0;

                int delivered = 0;
                if (_waitingQueue.TryGetValue(key, out var waiters))
                {
                    while (delivered < values.Length &&
                           waiters.TryDequeue(out var waiter))
                    {
                        if (waiter.Tcs.Task.IsCompleted)
                        {
                            continue;
                        }

                        if (waiter.Tcs.TrySetResult((key, values[delivered])))
                        {
                            delivered++;
                        }
                    }
                }

                // suppose we have 5 values to push, and 3 waiters. Then we will deliver 3 values to the waiters, and the remaining 2 values will be added to the list.
                var remainingValues = values.Skip(delivered).ToArray();
                if (remainingValues.Length > 0)
                {
                    RedisList list = GetOrCreateList(key);
                    list.Values.AddRange(remainingValues);
                }

                if (values.Length > 0)
                    MarkKeyModified(key);

                return RespWriter.Integer(existingLength + values.Length);
            }

            case "LPUSH":
            {
                var (key, values) = GetKeyAndValues(command);

                int existingLength = _store.TryGetValue(key, out var existingValue) &&
                                     existingValue is RedisList existingList
                    ? existingList.Values.Count
                    : 0;

                int delivered = 0;
                if (_waitingQueue.TryGetValue(key, out var waiters))
                {
                    for (int index = values.Length - 1;
                         index >= 0 && waiters.TryDequeue(out var waiter);
                         index--)
                    {
                        if (waiter.Tcs.Task.IsCompleted)
                        {
                            continue;
                        }

                        if (waiter.Tcs.TrySetResult((key, values[index])))
                        {
                            delivered++;
                        }
                    }
                }

                var remainingValues = values.Take(values.Length - delivered).ToArray();
                if (remainingValues.Length > 0)
                {
                    RedisList list = GetOrCreateList(key);
                    foreach (var value in remainingValues)
                    {
                        list.Values.Insert(0, value);
                    }
                }

                if (values.Length > 0)
                    MarkKeyModified(key);

                return RespWriter.Integer(existingLength + values.Length);
            }

            case "LRANGE":
            {
                string listKey = command.Arguments[0];
                int start = int.Parse(command.Arguments[1]);
                int end = int.Parse(command.Arguments[2]);
                
                if (!_store.TryGetValue(listKey, out var value))
                {
                    return RespWriter.Array([]);
                }
                
                if (value is not RedisList redisList)
                {
                    return RespWriter.Array([]);
                }
                        
                if (start < 0) start += redisList.Values.Count;
                if (end < 0) end += redisList.Values.Count;
                        
                int count = end - start + 1;
                
                var result = redisList.Values
                    .Skip(start)
                    .Take(count)
                    .ToList();
                
                return RespWriter.Array(result);
            }
            case "LLEN":
            {
                if (!_store.TryGetValue(command.Arguments[0], out var redisValue))
                {
                    return RespWriter.Integer(0);
                }

                if (redisValue is RedisList list)
                {
                    return RespWriter.Integer(list.Values.Count);
                }
                return RespWriter.Integer(0);
            }

            case "LPOP":
            {
                var (key, values) = GetKeyAndValues(command);

                if (!_store.TryGetValue(key, out var redisValue))
                {
                    return RespWriter.NullBulkString();
                }

                if (redisValue is not RedisList list) throw new InvalidOperationException("WRONGTYPE");
                
                var count = Math.Min(
                    values.Length > 0 ? int.Parse(values[0]) : 1,
                    list.Values.Count);

                var popped = list.PopLeft(count);

                if (popped.Count > 0)
                    MarkKeyModified(key);

                return count == 1
                    ? RespWriter.BulkString(popped[0])
                    : RespWriter.Array(popped);
            }

            case "BLPOP":
            {
                var (key, values) = GetKeyAndValues(command);
                double timeoutSeconds = values.Length > 0
                    ? double.Parse(values[0], System.Globalization.CultureInfo.InvariantCulture)
                    : 0;

                Console.WriteLine(
                    $"BLPOP received for key={key}");

                // no value available block
                var waitingClient = new WaitingClient(
                    new TaskCompletionSource<(string Key, string Value)>(
                        TaskCreationOptions.RunContinuationsAsynchronously));

                var queue = _waitingQueue.GetOrAdd(
                    key,
                    _ => new ConcurrentQueue<WaitingClient>());

                queue.Enqueue(waitingClient);

                Console.WriteLine($"Waiting on key: {key}");
                Console.WriteLine($"BLPOP waiter added. Queue count={queue.Count}");

                // Close the race between the initial empty check and enqueueing.
                if (_store.TryGetValue(key, out var redisValue) &&
                    redisValue is RedisList list && list.Values.Count > 0)
                {
                    var immediateValue = list.PopLeft();
                    if (immediateValue is not null &&
                        waitingClient.Tcs.TrySetResult((key, immediateValue)))
                    {
                        RemoveWaiter(key, waitingClient);
                        MarkKeyModified(key);
                        var result = await waitingClient.Tcs.Task;
                        return RespWriter.Array([result.Key, result.Value]);
                    }
                }

                var timeOutTask = timeoutSeconds == 0
                    ? Task.Delay(Timeout.InfiniteTimeSpan)
                    : Task.Delay(TimeSpan.FromSeconds(timeoutSeconds));

                var completedTask = await Task.WhenAny(waitingClient.Tcs.Task, timeOutTask);

                if (completedTask == waitingClient.Tcs.Task)
                {
                    var result = await waitingClient.Tcs.Task;
                    RemoveWaiter(key, waitingClient);
                    return RespWriter.Array([result.Key, result.Value]);
                }

                // A push may have completed at the exact same moment as the timeout.
                // Prefer the successful result if the waiter was notified.
                if (waitingClient.Tcs.Task.IsCompletedSuccessfully)
                {
                    var result = await waitingClient.Tcs.Task;
                    RemoveWaiter(key, waitingClient);
                    return RespWriter.Array([result.Key, result.Value]);
                }

                // Timeout occurred, remove the waiter and return null array.
                RemoveWaiter(key, waitingClient);
                waitingClient.Tcs.TrySetCanceled();
                return RespWriter.NullArray();
            }

            case "TYPE":
            {
                if (!_store.TryGetValue(command.Arguments[0], out var redisValue))
                {
                    return RespWriter.SimpleString("none");
                }

                return redisValue switch
                {
                    RedisString => RespWriter.SimpleString("string"),
                    RedisList => RespWriter.SimpleString("list"),
                    RedisStream => RespWriter.SimpleString("stream"),
                    _ => RespWriter.SimpleString("unknown")
                };
            }

            case "XADD":
            {
                string streamKey = command.Arguments[0];
                string entryId = command.Arguments[1];
                
                if (entryId == "0-0")
                {
                    return RespWriter.Error("ERR The ID specified in XADD must be greater than 0-0");
                }
                
                if (entryId == "*")
                {
                    entryId = GenerateStreamId().ToString();
                }
                
                RedisStream stream;
                if (_store.TryGetValue(streamKey, out var redisValue))
                {
                    if (redisValue is not RedisStream existingStream)
                    {
                        throw new InvalidOperationException("WRONGTYPE");
                    }
                    stream = existingStream;
                }
                else
                {
                    stream = new RedisStream(new List<StreamEntry>());
                    _store.TryAdd(streamKey, stream);
                }

                StreamId streamId;
                if (entryId.EndsWith("-*"))
                {
                    long timeStamp = long.Parse(entryId.Split(('-'))[0]); 
                    streamId = GenerateIdForTimeStamp(stream, timeStamp);
                }
                else
                {
                    streamId = ParseStreamId(entryId);
                    // ValidateStreamID(streamId, stream);
                    // remove the following check
                    if (streamId is { TimeStamp: 0, Sequence: 0 })
                    {
                        return RespWriter.Error(
                            "ERR The ID specified in XADD must be greater than 0-0");
                    }
                    if (stream.Entries.Any(e => e.Id.CompareTo(streamId) >= 0))
                    {
                        return RespWriter.Error("ERR The ID specified in XADD is equal or smaller than the target stream top item");
                    }
                }
                
                
                Dictionary<string, string> fields = new();
                for (int i = 2; i < command.Arguments.Length; i += 2)
                {
                    string field = command.Arguments[i];
                    string value = command.Arguments[i + 1];
                    fields[field] = value;
                }
                stream.Entries.Add(new StreamEntry(streamId, fields));
                MarkKeyModified(streamKey);

                if (_streamWaiters.TryGetValue(streamKey,
                        out var waiters))
                {
                    Console.WriteLine($"Waking stream readers for {streamKey}");
                    while (waiters.TryDequeue(out var waiter))
                    {
                        Console.WriteLine($"Found a waiter - {waiter.Task} for {streamKey}, waking it up");
                        waiter.TrySetResult(true);
                    }
                }
                
                return RespWriter.BulkString(streamId.ToString());
            }

            case "XRANGE":
            {
                string streamKey = command.Arguments[0];
                string startId = command.Arguments[1];
                string endId = command.Arguments[2];

                if (!_store.TryGetValue(streamKey, out var redisValue) || redisValue is not RedisStream stream)
                {
                    return RespWriter.NullArray();
                }

                StreamId startStreamId = ParseRangeId(startId, true);
                StreamId endStreamId = ParseRangeId(endId, false);

             

                var entriesInRange = stream.Entries
                    .Where(entry => 
                        entry.Id.CompareTo(startStreamId) >= 0 && 
                        entry.Id.CompareTo(endStreamId) <= 0)
                    .ToList();

                return RespWriter.StreamRange(entriesInRange);
            }
            
            case "XREAD":
            {
                long blockMiliseconds =  command.Arguments.Length > 0 && 
                                         string.Equals(
                                             command.Arguments[0], "BLOCK", StringComparison.OrdinalIgnoreCase)
                                                ? long.Parse(command.Arguments[1])
                                                : 0;
                
                int streamsIndex =
                    Array.FindIndex(
                        command.Arguments,
                        arg => string.Equals(
                            arg,
                            "STREAMS",
                            StringComparison.OrdinalIgnoreCase));
                
                int streamCount = (command.Arguments.Length - streamsIndex - 1) / 2;
                
                var streamNames = command.Arguments
                    .Skip(streamsIndex + 1)
                    .Take(streamCount)
                    .ToList();
                
                var ids = command.Arguments
                    .Skip(streamsIndex + 1 + streamCount)
                    .Take(streamCount)
                    .ToList();
                
                var resultEntries = QueryStream(streamNames, ids);
                if (resultEntries.Count > 0)
                    return RespWriter.StreamRead(resultEntries);
                
                var tcs = new TaskCompletionSource<bool>(
                    TaskCreationOptions.RunContinuationsAsynchronously);

                foreach (var streamName in streamNames)
                {
                    var queue = _streamWaiters.GetOrAdd(
                        streamName,
                        _ => new ConcurrentQueue<TaskCompletionSource<bool>>());
                    
                    queue.Enqueue(tcs);
                }
                
                if (blockMiliseconds == 0)
                {
                    await tcs.Task;
                }
                else
                {
                    var winner = await Task.WhenAny(
                        tcs.Task,
                        Task.Delay((int)blockMiliseconds));

                    // Timeout and stream wake-up can become ready at nearly the
                    // same time. Prefer the stream notification if it completed.
                    if (winner != tcs.Task && !tcs.Task.IsCompletedSuccessfully)
                    {
                        RemoveStreamWaiter(streamNames, tcs);
                        tcs.TrySetCanceled();
                        return RespWriter.NullArray();
                    }

                    if (tcs.Task.IsCompletedSuccessfully)
                    {
                        RemoveStreamWaiter(streamNames, tcs);
                    }
                }
                
                var updatedResult = QueryStream(streamNames, ids);
                Console.WriteLine(
                    $"Updated results count = {updatedResult.Count}");
                
                Console.WriteLine(updatedResult);
                
                if (updatedResult.Count > 0)
                    return RespWriter.StreamRead(updatedResult);
                
                return RespWriter.NullArray();
            }
            
            case "INCR":
            {
                string key = command.Arguments[0];
                if (!_store.TryGetValue(key, out var redisValue))
                {
                    _store[key] = new RedisString("1", null);
                    MarkKeyModified(key);
                    return RespWriter.Integer(1);
                }

                if (redisValue is not RedisString redisString)
                {
                    return RespWriter.Error("WRONGTYPE");
                }

                if (!long.TryParse(redisString.Value, out long currentValue))
                {
                    return RespWriter.Error("ERR value is not an integer or out of range");
                }

                var newValue = currentValue + 1;
                _store[key] = new RedisString(newValue.ToString(), null);
                MarkKeyModified(key);
                return RespWriter.Integer((int)newValue);
            }
            
            case "MULTI":
            {
                // For simplicity, we will just return OK for MULTI.
                // In a real implementation, you would want to handle the transaction state.
                clientContext.IsInTransaction = true;
                return RespWriter.Ok();
            }
            
            case "EXEC":
            {
                if (!clientContext.IsInTransaction)
                {
                    return RespWriter.Error("ERR EXEC without MULTI");
                }

                foreach (var watched in clientContext.WatchedKeys)
                {
                    long currentVersion = _keyVersions.GetValueOrDefault(watched.Key, 0);
                    if (currentVersion != watched.Value)
                    {
                        ResetTransaction(clientContext);
                        return RespWriter.NullArray();
                    }
                }

                clientContext.IsInTransaction = false;
                var response = new List<string>();

                foreach (var queuedCommand in clientContext.QueuedCommands)
                {
                    response.Add(await ExecuteAsync(queuedCommand, clientContext, serverConfig));
                }

                ResetTransaction(clientContext);
                return RespWriter.TransactionArray(response);
            }

            case "DISCARD":
            {
                if (!clientContext.IsInTransaction)
                {
                    return RespWriter.Error("ERR DISCARD without MULTI");
                }

                ResetTransaction(clientContext);
                return RespWriter.Ok();
            }

            case "WATCH":
            {
                if (clientContext.IsInTransaction)
                    return RespWriter.Error("ERR WATCH inside MULTI is not allowed");

                foreach (var key in command.Arguments)
                {
                    clientContext.WatchedKeys[key] = _keyVersions.GetValueOrDefault(key, 0);
                }

                return RespWriter.Ok();
            }

            case "UNWATCH":
            {
                clientContext.WatchedKeys.Clear();
                return RespWriter.Ok();
            }

            case "INFO":
            {
                string section = command.Arguments.Length > 0 ? command.Arguments[0]
                    : string.Empty;
                
                if (string.Equals(section, "Replication", StringComparison.OrdinalIgnoreCase))
                {
                    return RespWriter.BulkString(
                        // "# Replication\r\n" +
                        $"role:{serverConfig.Role}\r\n" +
                        $"{serverConfig.Role}_replid:{serverConfig.ReplicaConfig.ReplicationId}\r\n" +
                        $"{serverConfig.Role}_repl_offset:{serverConfig.ReplicaConfig.ReplicationOffset}\r\n");
                }

                return RespWriter.BulkString(string.Empty);
            }

            case "REPLCONF":
            {
                return RespWriter.Ok();
            }

            case "PSYNC":
            {
                return RespWriter.SimpleString(
                    $"FULLRESYNC {serverConfig.ReplicaConfig.ReplicationId} " +
                    $"{serverConfig.ReplicaConfig.ReplicationOffset}");
            }
            
            case "WAIT":
            {
                if (command.Arguments.Length < 2 ||
                    !int.TryParse(command.Arguments[0], out int requiredReplicas) ||
                    !int.TryParse(command.Arguments[1], out int timeoutMilliseconds))
                {
                    return RespWriter.Error("ERR wrong number of arguments for 'wait' command");
                }

                int acknowledged = await replicationManager.WaitForAcknowledgementsAsync(
                    requiredReplicas,
                    timeoutMilliseconds);

                return RespWriter.Integer(acknowledged);
            }

            default:
                return RespWriter.NullBulkString();
        }
    }

    private static StreamId GenerateIdForTimeStamp(RedisStream stream, long timestamp)
    {
        var entriesWithSameTimestamp = stream.Entries
            .Where(e => e.Id.TimeStamp == timestamp)
            .ToList();

        
        if (entriesWithSameTimestamp.Count == 0)
        {
            return timestamp == 0 ? new StreamId(timestamp, 1) : new StreamId(timestamp, 0);
        }

        long nextSequence = entriesWithSameTimestamp.Max(e => e.Id.Sequence) + 1;
        return new StreamId(timestamp, nextSequence);
    }

    private RedisList GetOrCreateList(string listKey)
    {
        if (_store.TryGetValue(listKey, out var redisValue))
        {
            if (redisValue is RedisList list)
            {
                return list;
            }

            throw new InvalidOperationException("WRONGTYPE");
        }

        var listValue = new RedisList([]);
        _store.TryAdd(listKey, listValue);
        return listValue;
    }

    private static (string Key, string[] Values)
        GetKeyAndValues(RedisCommand command)
    {
        return (command.Arguments[0], command.Arguments.Skip(1).ToArray());
    }

    private void RemoveWaiter(string key, WaitingClient waiter)
    {
        if (_waitingQueue.TryGetValue(key, out var queue))
        {
            var newQueue = new ConcurrentQueue<WaitingClient>(queue.Where(w => w != waiter));
            _waitingQueue[key] = newQueue;
        }
    }

    private void MarkKeyModified(string key)
    {
        _keyVersions.AddOrUpdate(key, 1, (_, version) => version + 1);
    }

    private void RemoveStreamWaiter(
        IEnumerable<string> streamNames,
        TaskCompletionSource<bool> waiter)
    {
        foreach (var streamName in streamNames)
        {
            if (_streamWaiters.TryGetValue(streamName, out var queue))
            {
                var remaining = new ConcurrentQueue<TaskCompletionSource<bool>>(
                    queue.Where(waiting => waiting != waiter));

                _streamWaiters[streamName] = remaining;
            }
        }
    }

    
    private static StreamId GenerateStreamId()
    {
        long timestamp = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        long sequence = 0; // For simplicity, we can keep this as 0. In a real implementation, we would increment this for each entry added in the same millisecond.
        return new StreamId(timestamp, sequence);
    }

    
    private static StreamId ParseStreamId(string id)
    {
        var parts = id.Split('-');
        long timestamp = long.Parse(parts[0]);
        long sequence = long.Parse(parts[1]);
        return new StreamId(timestamp, sequence);
    }

    
    private static StreamId ParseRangeId(string id, bool isStart)
    {
        if (id == "-")
        {
            return isStart ? new StreamId(0, 0) : new StreamId(long.MaxValue, long.MaxValue);
        }

        if (id == "+")
        {
            return isStart ? new StreamId(long.MinValue, long.MinValue) : new StreamId(long.MaxValue, long.MaxValue);
        }

        var parts = id.Split('-');
        
        var timestampPart = long.Parse(parts[0]);
        
        if (parts.Length == 2)
            return new StreamId(timestampPart, long.Parse(parts[1]));

        return new StreamId(timestampPart, isStart ? 0 : long.MaxValue);
    }

    private List<StreamReadResult> QueryStream(
        IList<string> streamNames,
        IList<string> ids)
    {
        var resultEntries = new List<StreamReadResult>();

        for (int i = 0; i < streamNames.Count; i++)
        {
            if (ids[i] == "$")
            {
                if (_store.TryGetValue(streamNames[i], out var streamValue) &&
                    streamValue is RedisStream strm)
                {
                    if (strm.Entries.Count > 0)
                    {
                        ids[i] = strm.Entries[^1].Id.ToString(); // Get the last entry's ID
                    }
                    else
                    {
                        ids[i] = "0-0"; // If the stream is empty, use "0-0" as the last ID
                    }
                }
            }
            string streamKey = streamNames[i];
            string lastId = ids[i];

            if (!_store.TryGetValue(streamKey, out var redisValue) || redisValue is not RedisStream stream)
            {
                continue;
            }

            StreamId lastStreamId = ParseStreamId(lastId);
            var entriesAfterLastId = stream.Entries
                .Where(entry => entry.Id.CompareTo(lastStreamId) > 0)
                .ToList();

            if (entriesAfterLastId.Count > 0)
                resultEntries.Add(new StreamReadResult(streamKey, entriesAfterLastId));
        }

        return resultEntries;
    }

    private static void ResetTransaction(ClientContext clientContext)
    {
        clientContext.IsInTransaction = false;
        clientContext.QueuedCommands.Clear();
        clientContext.WatchedKeys.Clear();
    }
}

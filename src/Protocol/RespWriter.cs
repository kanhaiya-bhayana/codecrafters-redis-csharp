using System.Text;
using codecrafters_redis.DTOs;

namespace codecrafters_redis.Protocol;

public static class RespWriter
{
    public static string Ok() =>
        "+OK\r\n";
    
    public static string SimpleString(string value) =>
        $"+{value}\r\n";

    public static string BulkString(string value) =>
        $"${value.Length}\r\n{value}\r\n";

    public static string BulkStringWithoutTrailing(string value) =>
        $"${value.Length}\r\n{value}";

    public static string NullBulkString() =>
        "$-1\r\n";

    public static string Integer(int? value) =>
        $":{value}\r\n";
    
    public static string NullArray() =>
        "*-1\r\n";
    public static string Error(string message) =>
        $"-{message}\r\n";

    public static string Array(IEnumerable<string> values)
    {
        var items = values.ToList();
        
        StringBuilder sb = new();
        sb.Append($"*{items.Count}\r\n");

        foreach (var item in items)
        {
            sb.Append(BulkString(item));
        }
        
        return sb.ToString();
    }

    public static string TransactionArray(IEnumerable<string> encodedResults)
    {
        var items = encodedResults.ToList();

        StringBuilder sb = new();
        sb.Append($"*{items.Count}\r\n");

        foreach (var item in items)
        {
            sb.Append(item);
        }

        return sb.ToString();
    }
    
    public static string StreamRange(IEnumerable<StreamEntry> entries)
    {
        var items = entries.ToList();
        
        StringBuilder sb = new();
        sb.Append($"*{items.Count}\r\n");

        foreach (var item in items)
        {
            // Entry itself: [id, [field1, value1, field2, value2, ...]]
            sb.Append($"*2\r\n");
            
            // id
            sb.Append(BulkString(item.Id.ToString()));
            
            // field value array
            sb.Append($"*{item.Fields.Count * 2}\r\n");
            foreach (var field in item.Fields)
            {
                sb.Append(BulkString(field.Key));
                sb.Append(BulkString(field.Value));
            }
        }
        
        return sb.ToString();
    }
    
    
    public static string StreamRead(IEnumerable<StreamReadResult> streams)
    {
        var streamResults = streams.ToList();
        
        StringBuilder sb = new();
        
        // outer array = number of streams
        sb.Append($"*{streamResults.Count}\r\n");

        foreach (var stream in streamResults)
        {
            // Each stream read result: [streamName, [entries]]
            sb.Append($"*2\r\n");
            
            // stream name
            sb.Append(BulkString(stream.StreamName));
            
            // entries array
            sb.Append(
                $"*{stream.Entries.Count}\r\n");

            foreach (var entry in stream.Entries)
            {
                // Each entry: [id, [field1, value1, field2, value2, ...]]
                sb.Append($"*2\r\n");
                
                // id
                sb.Append(BulkString(entry.Id.ToString()));
                
                // field value array
                sb.Append($"*{entry.Fields.Count * 2}\r\n"); // why multiply by 2? because each field has a key and a value, so for each field we need to account for both the key and the value in the RESP array.
                foreach (var field in entry.Fields)
                {
                    sb.Append(BulkString(field.Key));
                    sb.Append(BulkString(field.Value));
                }
            }
        }
        
        return sb.ToString();
    }
    public static string StreamRead(string streamId, IEnumerable<StreamEntry> entries)
    {
        var items = entries.ToList();
        
        StringBuilder sb = new();
        
        // Outer array
        sb.Append($"*1\r\n");
        
        // [streamId, [entries]]
        sb.Append($"*2\r\n");
        
        sb.Append(BulkString(streamId));
        
        sb.Append($"*{items.Count}\r\n");

        foreach (var item in items)
        {
            // Entry itself: [id, [field1, value1, field2, value2, ...]]
            sb.Append($"*2\r\n");
            
            // id
            sb.Append(BulkString(item.Id.ToString()));
            
            // field value array
            sb.Append($"*{item.Fields.Count * 2}\r\n");
            foreach (var field in item.Fields)
            {
                sb.Append(BulkString(field.Key));
                sb.Append(BulkString(field.Value));
            }
        }
        
        return sb.ToString();
    }

}
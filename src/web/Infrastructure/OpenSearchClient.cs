using System.Net;
using System.Text;
using System.Text.Json;

namespace Demo.Web.Infrastructure;

public sealed record SearchHit(string Id, string Index, JsonElement Source);

public sealed record SearchResult(long Total, IReadOnlyList<SearchHit> Hits);

/// <summary>One row of _cat/indices: name, document count, store size in bytes.</summary>
public sealed record IndexStat(string Index, long Docs, long Bytes, long Segments = 0);

/// <summary>The few OpenSearch operations the web app needs. Reads go to OpenSearch directly, not through Toxiproxy.</summary>
public interface IOpenSearchClient
{
    /// <summary>Runs a _search. Returns null when no index matches (404), so a missing generation is not an error.</summary>
    Task<SearchResult?> SearchAsync(string index, object body, CancellationToken ct);
    Task<bool> IndexExistsAsync(string index, CancellationToken ct);
    Task CreateIndexAsync(string index, object body, CancellationToken ct);
    Task DeleteIndexAsync(string index, CancellationToken ct);
    Task<int> BulkIndexAsync(string index, IEnumerable<(string Id, object Doc)> docs, CancellationToken ct);
    Task<long> CountAsync(string index, CancellationToken ct);
    Task<IReadOnlyList<string>> ListIndicesAsync(string pattern, CancellationToken ct);
    Task<bool> PingAsync(CancellationToken ct);
}

/// <summary>
/// The index-level calls of the Storage page and the aging step: the index list with sizes, the write index
/// of an alias, the write block and the _meta of each index, and plain JSON calls on a path.
/// </summary>
public interface IOpenSearchAdmin
{
    Task<IReadOnlyList<IndexStat>> CatIndicesAsync(string pattern, CancellationToken ct);
    /// <summary>The index the alias writes to; null when the alias does not exist.</summary>
    Task<string?> WriteIndexAsync(string alias, CancellationToken ct);
    /// <summary>index.blocks.write of every index the pattern matches.</summary>
    Task<IReadOnlyDictionary<string, bool>> WriteBlocksAsync(string pattern, CancellationToken ct);
    /// <summary>The mapping _meta of every index the pattern matches (indices without one are left out).</summary>
    Task<IReadOnlyDictionary<string, JsonElement>> MetaAsync(string pattern, CancellationToken ct);
    /// <summary>GET a path; null on 404.</summary>
    Task<JsonElement?> GetAsync(string path, CancellationToken ct);
    /// <summary>PUT a JSON body; null on 404.</summary>
    Task<JsonElement?> PutAsync(string path, string json, CancellationToken ct);
    /// <summary>POST a JSON body (or none); null on 404.</summary>
    Task<JsonElement?> PostAsync(string path, string? json, CancellationToken ct);
    /// <summary>DELETE a path (a transform job); a missing one is not an error.</summary>
    Task DeleteAsync(string path, CancellationToken ct);
    Task DeleteIndexAsync(string index, CancellationToken ct);
}

public sealed class OpenSearchClient(HttpClient http) : IOpenSearchClient, IOpenSearchAdmin
{
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);

    public async Task<SearchResult?> SearchAsync(string index, object body, CancellationToken ct)
    {
        using var req = new HttpRequestMessage(HttpMethod.Post, $"/{index}/_search?ignore_unavailable=true&allow_no_indices=true")
        {
            Content = JsonContent(body)
        };
        using var res = await http.SendAsync(req, ct);
        if (res.StatusCode == HttpStatusCode.NotFound)
        {
            return null;
        }
        res.EnsureSuccessStatusCode();
        using var doc = JsonDocument.Parse(await res.Content.ReadAsStringAsync(ct));
        var hitsNode = doc.RootElement.GetProperty("hits");
        var total = hitsNode.TryGetProperty("total", out var t)
            ? (t.ValueKind == JsonValueKind.Object ? t.GetProperty("value").GetInt64() : t.GetInt64())
            : 0;
        var hits = new List<SearchHit>();
        foreach (var h in hitsNode.GetProperty("hits").EnumerateArray())
        {
            hits.Add(new SearchHit(
                h.GetProperty("_id").GetString() ?? "",
                h.GetProperty("_index").GetString() ?? "",
                h.TryGetProperty("_source", out var s) ? s.Clone() : default));
        }
        return new SearchResult(total, hits);
    }

    public async Task<bool> IndexExistsAsync(string index, CancellationToken ct)
    {
        using var res = await http.SendAsync(new HttpRequestMessage(HttpMethod.Head, $"/{index}"), ct);
        return res.IsSuccessStatusCode;
    }

    public async Task CreateIndexAsync(string index, object body, CancellationToken ct)
    {
        using var res = await http.PutAsync($"/{index}", JsonContent(body), ct);
        res.EnsureSuccessStatusCode();
    }

    public async Task DeleteIndexAsync(string index, CancellationToken ct)
    {
        using var res = await http.DeleteAsync($"/{index}", ct);
        if (res.StatusCode != HttpStatusCode.NotFound)
        {
            res.EnsureSuccessStatusCode();
        }
    }

    public async Task<int> BulkIndexAsync(string index, IEnumerable<(string Id, object Doc)> docs, CancellationToken ct)
    {
        var count = 0;
        var sb = new StringBuilder();
        foreach (var (id, d) in docs)
        {
            sb.Append("{\"index\":{\"_id\":").Append(JsonSerializer.Serialize(id)).Append("}}\n");
            sb.Append(JsonSerializer.Serialize(d, Json)).Append('\n');
            count++;
            if (count % 1000 == 0)
            {
                await SendBulk(index, sb, ct);
                sb.Clear();
            }
        }
        if (sb.Length > 0)
        {
            await SendBulk(index, sb, ct);
        }
        using var refresh = await http.PostAsync($"/{index}/_refresh", null, ct);
        return count;
    }

    private async Task SendBulk(string index, StringBuilder body, CancellationToken ct)
    {
        using var content = new StringContent(body.ToString(), Encoding.UTF8, "application/x-ndjson");
        using var res = await http.PostAsync($"/{index}/_bulk", content, ct);
        res.EnsureSuccessStatusCode();
        using var doc = JsonDocument.Parse(await res.Content.ReadAsStringAsync(ct));
        if (doc.RootElement.TryGetProperty("errors", out var e) && e.GetBoolean())
        {
            throw new InvalidOperationException("bulk index reported errors");
        }
    }

    public async Task<long> CountAsync(string index, CancellationToken ct)
    {
        using var res = await http.GetAsync($"/{index}/_count", ct);
        if (res.StatusCode == HttpStatusCode.NotFound)
        {
            return 0;
        }
        res.EnsureSuccessStatusCode();
        using var doc = JsonDocument.Parse(await res.Content.ReadAsStringAsync(ct));
        return doc.RootElement.GetProperty("count").GetInt64();
    }

    public async Task<IReadOnlyList<string>> ListIndicesAsync(string pattern, CancellationToken ct)
    {
        using var res = await http.GetAsync($"/_cat/indices/{pattern}?format=json&h=index", ct);
        if (res.StatusCode == HttpStatusCode.NotFound)
        {
            return [];
        }
        res.EnsureSuccessStatusCode();
        using var doc = JsonDocument.Parse(await res.Content.ReadAsStringAsync(ct));
        return doc.RootElement.EnumerateArray().Select(x => x.GetProperty("index").GetString() ?? "").OrderBy(x => x, StringComparer.Ordinal).ToList();
    }

    public async Task<bool> PingAsync(CancellationToken ct)
    {
        try
        {
            using var res = await http.GetAsync("/_cluster/health", ct);
            return res.IsSuccessStatusCode;
        }
        catch (Exception ex) when (ex is HttpRequestException or TaskCanceledException)
        {
            return false;
        }
    }

    public async Task<IReadOnlyList<IndexStat>> CatIndicesAsync(string pattern, CancellationToken ct)
    {
        var root = await GetAsync($"/_cat/indices/{pattern}?format=json&h=index,docs.count,store.size,segments.count&bytes=b", ct);
        if (root is not { ValueKind: JsonValueKind.Array } arr)
        {
            return [];
        }
        static long L(JsonElement e, string name) =>
            e.TryGetProperty(name, out var v) && long.TryParse(v.ValueKind == JsonValueKind.String ? v.GetString() : v.GetRawText(), out var n) ? n : 0;
        return arr.EnumerateArray()
            .Select(x => new IndexStat(x.GetProperty("index").GetString() ?? "", L(x, "docs.count"), L(x, "store.size"), L(x, "segments.count")))
            .OrderBy(x => x.Index, StringComparer.Ordinal).ToList();
    }

    public async Task<string?> WriteIndexAsync(string alias, CancellationToken ct)
    {
        var root = await GetAsync($"/_alias/{alias}", ct);
        if (root is not { ValueKind: JsonValueKind.Object } obj)
        {
            return null;
        }
        string? only = null;
        var count = 0;
        foreach (var idx in obj.EnumerateObject())
        {
            count++;
            only = idx.Name;
            if (idx.Value.TryGetProperty("aliases", out var a) && a.TryGetProperty(alias, out var def)
                && def.TryGetProperty("is_write_index", out var w) && w.ValueKind == JsonValueKind.True)
            {
                return idx.Name;
            }
        }
        // an alias on a single index without the flag writes to that index
        return count == 1 ? only : null;
    }

    public async Task<IReadOnlyDictionary<string, bool>> WriteBlocksAsync(string pattern, CancellationToken ct)
    {
        var root = await GetAsync($"/{pattern}/_settings/index.blocks.write?flat_settings=true&ignore_unavailable=true&allow_no_indices=true", ct);
        var map = new Dictionary<string, bool>(StringComparer.Ordinal);
        if (root is { ValueKind: JsonValueKind.Object } obj)
        {
            foreach (var idx in obj.EnumerateObject())
            {
                map[idx.Name] = idx.Value.TryGetProperty("settings", out var s) && s.TryGetProperty("index.blocks.write", out var v)
                    && string.Equals(v.ValueKind == JsonValueKind.String ? v.GetString() : v.GetRawText(), "true", StringComparison.OrdinalIgnoreCase);
            }
        }
        return map;
    }

    public async Task<IReadOnlyDictionary<string, JsonElement>> MetaAsync(string pattern, CancellationToken ct)
    {
        var root = await GetAsync($"/{pattern}/_mapping?ignore_unavailable=true&allow_no_indices=true", ct);
        var map = new Dictionary<string, JsonElement>(StringComparer.Ordinal);
        if (root is { ValueKind: JsonValueKind.Object } obj)
        {
            foreach (var idx in obj.EnumerateObject())
            {
                if (idx.Value.TryGetProperty("mappings", out var m) && m.TryGetProperty("_meta", out var meta) && meta.ValueKind == JsonValueKind.Object)
                {
                    map[idx.Name] = meta.Clone();
                }
            }
        }
        return map;
    }

    public Task<JsonElement?> GetAsync(string path, CancellationToken ct) => SendAsync(HttpMethod.Get, path, null, ct);

    public Task<JsonElement?> PutAsync(string path, string json, CancellationToken ct) => SendAsync(HttpMethod.Put, path, json, ct);

    public Task<JsonElement?> PostAsync(string path, string? json, CancellationToken ct) => SendAsync(HttpMethod.Post, path, json, ct);

    public Task DeleteAsync(string path, CancellationToken ct) => SendAsync(HttpMethod.Delete, path, null, ct);

    private async Task<JsonElement?> SendAsync(HttpMethod method, string path, string? json, CancellationToken ct)
    {
        using var req = new HttpRequestMessage(method, path);
        if (json is not null)
        {
            req.Content = new StringContent(json, Encoding.UTF8, "application/json");
        }
        using var res = await http.SendAsync(req, ct);
        if (res.StatusCode == HttpStatusCode.NotFound)
        {
            return null;
        }
        var text = await res.Content.ReadAsStringAsync(ct);
        if (!res.IsSuccessStatusCode)
        {
            throw new HttpRequestException($"{method} {path} -> HTTP {(int)res.StatusCode}: {text}", null, res.StatusCode);
        }
        if (string.IsNullOrWhiteSpace(text))
        {
            return null;
        }
        using var doc = JsonDocument.Parse(text);
        return doc.RootElement.Clone();
    }

    private static StringContent JsonContent(object body) =>
        new(JsonSerializer.Serialize(body, Json), Encoding.UTF8, "application/json");
}

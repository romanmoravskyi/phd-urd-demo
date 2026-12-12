using System.Text.Json;
using Demo.Web;
using Demo.Web.Infrastructure;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;

namespace Demo.Web.Tests;

/// <summary>
/// In-memory OpenSearch: documents are registered per index name; a search against a pattern
/// (trailing *) returns the documents of every matching index that satisfy a small subset of the
/// query DSL (term, terms, ids, range, bool.filter / must, match_all). Enough for the lookup chain.
/// </summary>
public sealed class FakeOpenSearch : IOpenSearchClient
{
    public Dictionary<string, List<(string Id, JsonElement Doc)>> Indices { get; } = [];
    public bool Unreachable { get; set; }
    public List<(string Index, string Body)> Searches { get; } = [];

    public void Add(string index, string id, object doc)
    {
        if (!Indices.TryGetValue(index, out var list))
        {
            list = [];
            Indices[index] = list;
        }
        list.Add((id, JsonSerializer.SerializeToElement(doc, new JsonSerializerOptions(JsonSerializerDefaults.Web))));
    }

    public Task<SearchResult?> SearchAsync(string index, object body, CancellationToken ct)
    {
        if (Unreachable)
        {
            throw new HttpRequestException("fake: unreachable");
        }
        var bodyJson = JsonSerializer.Serialize(body, new JsonSerializerOptions(JsonSerializerDefaults.Web));
        Searches.Add((index, bodyJson));
        var matching = Indices.Where(kv => Matches(index, kv.Key)).ToList();
        if (matching.Count == 0)
        {
            return Task.FromResult<SearchResult?>(null);
        }
        using var q = JsonDocument.Parse(bodyJson);
        var size = q.RootElement.TryGetProperty("size", out var s) ? s.GetInt32() : 10;
        var query = q.RootElement.TryGetProperty("query", out var qq) ? qq : default;
        var hits = new List<SearchHit>();
        foreach (var (name, docs) in matching)
        {
            foreach (var (id, doc) in docs)
            {
                if (query.ValueKind == JsonValueKind.Undefined || Eval(query, id, doc))
                {
                    hits.Add(new SearchHit(id, name, doc));
                }
            }
        }
        if (q.RootElement.TryGetProperty("sort", out var sort) && sort.ValueKind == JsonValueKind.Array && sort.GetArrayLength() > 0)
        {
            // first sort key only, numeric field, "asc" or "desc"
            var key = sort[0].EnumerateObject().First();
            double At(SearchHit h) => h.Source.TryGetProperty(key.Name, out var v) && v.ValueKind == JsonValueKind.Number ? v.GetDouble() : double.MinValue;
            hits = key.Value.GetString() == "desc" ? hits.OrderByDescending(At).ToList() : hits.OrderBy(At).ToList();
        }
        return Task.FromResult<SearchResult?>(new SearchResult(hits.Count, hits.Take(size).ToList()));
    }

    private static bool Matches(string pattern, string index) =>
        pattern.EndsWith('*') ? index.StartsWith(pattern[..^1], StringComparison.Ordinal) : pattern == index;

    private static bool Eval(JsonElement query, string id, JsonElement doc)
    {
        if (query.TryGetProperty("match_all", out _))
        {
            return true;
        }
        if (query.TryGetProperty("term", out var term))
        {
            var p = term.EnumerateObject().First();
            return doc.TryGetProperty(p.Name, out var v) && v.ToString() == p.Value.ToString();
        }
        if (query.TryGetProperty("terms", out var terms))
        {
            var p = terms.EnumerateObject().First();
            return doc.TryGetProperty(p.Name, out var v) && p.Value.EnumerateArray().Any(x => x.ToString() == v.ToString());
        }
        if (query.TryGetProperty("ids", out var ids))
        {
            return ids.GetProperty("values").EnumerateArray().Any(x => x.GetString() == id);
        }
        if (query.TryGetProperty("range", out var range))
        {
            var p = range.EnumerateObject().First();
            if (!doc.TryGetProperty(p.Name, out var v) || v.ValueKind != JsonValueKind.Number)
            {
                return false;
            }
            var d = v.GetDouble();
            if (p.Value.TryGetProperty("gte", out var gte) && d < gte.GetDouble()) return false;
            if (p.Value.TryGetProperty("lte", out var lte) && d > lte.GetDouble()) return false;
            if (p.Value.TryGetProperty("gt", out var gt) && d <= gt.GetDouble()) return false;
            if (p.Value.TryGetProperty("lt", out var lt) && d >= lt.GetDouble()) return false;
            return true;
        }
        if (query.TryGetProperty("bool", out var b))
        {
            foreach (var clause in new[] { "filter", "must" })
            {
                if (b.TryGetProperty(clause, out var arr) && arr.EnumerateArray().Any(c => !Eval(c, id, doc)))
                {
                    return false;
                }
            }
            if (b.TryGetProperty("should", out var should))
            {
                return should.EnumerateArray().Any(c => Eval(c, id, doc));
            }
            return true;
        }
        if (query.TryGetProperty("wildcard", out var wc))
        {
            var p = wc.EnumerateObject().First();
            var needle = p.Value.GetProperty("value").GetString()!.Trim('*');
            return doc.TryGetProperty(p.Name, out var v) && v.ToString().Contains(needle, StringComparison.OrdinalIgnoreCase);
        }
        return false;
    }

    public Task<bool> IndexExistsAsync(string index, CancellationToken ct) => Task.FromResult(Indices.ContainsKey(index));

    public Task CreateIndexAsync(string index, object body, CancellationToken ct)
    {
        Indices[index] = [];
        return Task.CompletedTask;
    }

    public Task DeleteIndexAsync(string index, CancellationToken ct)
    {
        Indices.Remove(index);
        return Task.CompletedTask;
    }

    public Task<int> BulkIndexAsync(string index, IEnumerable<(string Id, object Doc)> docs, CancellationToken ct)
    {
        var n = 0;
        foreach (var (id, doc) in docs)
        {
            Add(index, id, doc);
            n++;
        }
        return Task.FromResult(n);
    }

    public Task<long> CountAsync(string index, CancellationToken ct) =>
        Task.FromResult<long>(Indices.TryGetValue(index, out var l) ? l.Count : 0);

    public Task<IReadOnlyList<string>> ListIndicesAsync(string pattern, CancellationToken ct) =>
        Task.FromResult<IReadOnlyList<string>>(Indices.Keys.Where(k => Matches(pattern, k)).OrderBy(k => k, StringComparer.Ordinal).ToList());

    public Task<bool> PingAsync(CancellationToken ct) => Task.FromResult(!Unreachable);
}

public sealed class FakeToxiproxy : IToxiproxyClient
{
    public int? Latency { get; set; } = 0;
    public List<string> Calls { get; } = [];

    public Task SetLatencyAsync(string proxy, string toxic, int latencyMs, CancellationToken ct)
    {
        Calls.Add($"set {proxy}/{toxic} {latencyMs}");
        Latency = latencyMs;
        return Task.CompletedTask;
    }

    public Task RemoveLatencyAsync(string proxy, string toxic, CancellationToken ct)
    {
        Calls.Add($"remove {proxy}/{toxic}");
        Latency = 0;
        return Task.CompletedTask;
    }

    public Task<int?> GetLatencyAsync(string proxy, string toxic, CancellationToken ct) => Task.FromResult(Latency);
}

public sealed class FakeProcessRunner : IProcessRunner
{
    public List<(string File, string Args)> Calls { get; } = [];
    public int ExitCode { get; set; }
    public Action? OnRun { get; set; }

    public Task<ProcessResult> RunAsync(string fileName, IReadOnlyList<string> args, string workingDirectory, TimeSpan timeout, CancellationToken ct)
    {
        Calls.Add((fileName, string.Join(' ', args)));
        OnRun?.Invoke();
        return Task.FromResult(new ProcessResult(ExitCode, ""));
    }
}

public sealed class FakeFlink : IFlinkClient
{
    public FlinkOverview? Overview { get; set; } = new([new FlinkJob("job-1", "URD-water-network-demo", "RUNNING")], 1);
    public Task<FlinkOverview?> OverviewAsync(CancellationToken ct) => Task.FromResult(Overview);

    /// <summary>The run parameters every job answers with; null as if Flink did not answer.</summary>
    public IReadOnlyDictionary<string, string>? Parameters { get; set; } = new Dictionary<string, string>();
    public int ParameterCalls { get; private set; }

    public Task<IReadOnlyDictionary<string, string>?> JobParametersAsync(string jobId, CancellationToken ct)
    {
        ParameterCalls++;
        return Task.FromResult(Parameters);
    }
}

public sealed class FakePrometheus : IPrometheusClient
{
    public bool Up { get; set; } = true;
    public double? Level { get; set; } = 2;
    public double? Backpressure { get; set; } = 0;

    public Task<double?> QueryScalarAsync(string query, CancellationToken ct) =>
        Task.FromResult(query.Contains("provenanceLevelScore", StringComparison.Ordinal) ? Level : Backpressure);

    /// <summary>The level series a range query answers from; null makes the query fail as if Prometheus were down.</summary>
    public List<(long At, double Value)>? LevelSeries { get; set; } = [];
    public List<(long From, long To, int Step)> RangeQueries { get; } = [];

    public Task<IReadOnlyList<(long At, double Value)>?> QueryRangeAsync(string query, long fromMs, long toMs, int stepSeconds, CancellationToken ct)
    {
        RangeQueries.Add((fromMs, toMs, stepSeconds));
        IReadOnlyList<(long At, double Value)>? r = LevelSeries?.Where(p => p.At >= fromMs && p.At <= toMs).ToList();
        return Task.FromResult(r);
    }

    public Task<bool> PingAsync(CancellationToken ct) => Task.FromResult(Up);
}

/// <summary>A producer that keeps what it was asked to send; <see cref="Fail"/> makes it act as a broker that is down.</summary>
public sealed class FakeKafkaProducer : Demo.Web.Incidents.IKafkaJsonProducer
{
    public List<(string Topic, string? Key, string Json)> Sent { get; } = [];
    public bool Fail { get; set; }

    public Task ProduceAsync(string topic, string? key, string json, CancellationToken ct)
    {
        if (Fail)
        {
            throw new Confluent.Kafka.KafkaException(new Confluent.Kafka.Error(Confluent.Kafka.ErrorCode.Local_Transport));
        }
        Sent.Add((topic, key, json));
        return Task.CompletedTask;
    }

    public int Renewed { get; private set; }

    public void Renew() => Renewed++;
}

public static class TestHelpers
{
    public static IOptions<DemoOptions> Options(Action<DemoOptions>? configure = null)
    {
        var o = new DemoOptions { RepoRoot = TempRoot() };
        configure?.Invoke(o);
        return Microsoft.Extensions.Options.Options.Create(o);
    }

    public static string TempRoot()
    {
        var dir = Path.Combine(Path.GetTempPath(), "demo-web-tests", Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(dir);
        return dir;
    }

    public static string RepoRoot()
    {
        var dir = new DirectoryInfo(AppContext.BaseDirectory);
        while (dir is not null && !File.Exists(Path.Combine(dir.FullName, "Demo.slnx")))
        {
            dir = dir.Parent;
        }
        return dir?.FullName ?? throw new InvalidOperationException("Demo.slnx not found above the test directory");
    }

    public static NullLogger<T> Log<T>() => NullLogger<T>.Instance;
}

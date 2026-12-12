using System.Text.Json;

namespace Demo.Web.Infrastructure;

/// <summary>A job of the REST overview; StartTime is epoch milliseconds (0 when the overview has none).</summary>
public sealed record FlinkJob(string JobId, string Name, string State, long StartTime = 0);

public sealed record FlinkOverview(IReadOnlyList<FlinkJob> Jobs, int TaskManagers);

public interface IFlinkClient
{
    /// <summary>Jobs and TaskManager count from the REST overview; null when Flink REST is unreachable.</summary>
    Task<FlinkOverview?> OverviewAsync(CancellationToken ct);

    /// <summary>
    /// The run parameters of a job (its global job parameters, the user-config of <c>/jobs/{id}/config</c>); empty when
    /// the job publishes none, null when Flink REST is unreachable or does not know the job.
    /// </summary>
    Task<IReadOnlyDictionary<string, string>?> JobParametersAsync(string jobId, CancellationToken ct);
}

public sealed class FlinkClient(HttpClient http) : IFlinkClient
{
    public async Task<FlinkOverview?> OverviewAsync(CancellationToken ct)
    {
        try
        {
            using var jobsRes = await http.GetAsync("/jobs/overview", ct);
            if (!jobsRes.IsSuccessStatusCode)
            {
                return null;
            }
            using var jobsDoc = JsonDocument.Parse(await jobsRes.Content.ReadAsStringAsync(ct));
            var jobs = new List<FlinkJob>();
            foreach (var j in jobsDoc.RootElement.GetProperty("jobs").EnumerateArray())
            {
                jobs.Add(new FlinkJob(
                    j.GetProperty("jid").GetString() ?? "",
                    j.GetProperty("name").GetString() ?? "",
                    j.GetProperty("state").GetString() ?? "",
                    j.TryGetProperty("start-time", out var st) && st.ValueKind == JsonValueKind.Number ? st.GetInt64() : 0));
            }
            var taskManagers = 0;
            using var ovRes = await http.GetAsync("/overview", ct);
            if (ovRes.IsSuccessStatusCode)
            {
                using var ovDoc = JsonDocument.Parse(await ovRes.Content.ReadAsStringAsync(ct));
                if (ovDoc.RootElement.TryGetProperty("taskmanagers", out var tm))
                {
                    taskManagers = tm.GetInt32();
                }
            }
            return new FlinkOverview(jobs, taskManagers);
        }
        catch (Exception ex) when (ex is HttpRequestException or TaskCanceledException or JsonException)
        {
            return null;
        }
    }

    public async Task<IReadOnlyDictionary<string, string>?> JobParametersAsync(string jobId, CancellationToken ct)
    {
        try
        {
            using var res = await http.GetAsync("/jobs/" + Uri.EscapeDataString(jobId) + "/config", ct);
            if (!res.IsSuccessStatusCode)
            {
                return null;
            }
            using var doc = JsonDocument.Parse(await res.Content.ReadAsStringAsync(ct));
            return ParseJobParameters(doc.RootElement);
        }
        catch (Exception ex) when (ex is HttpRequestException or TaskCanceledException or JsonException)
        {
            return null;
        }
    }

    /// <summary>The string values of <c>execution-config.user-config</c>; empty when the answer has none.</summary>
    internal static IReadOnlyDictionary<string, string> ParseJobParameters(JsonElement root)
    {
        var result = new Dictionary<string, string>(StringComparer.Ordinal);
        if (root.ValueKind == JsonValueKind.Object
            && root.TryGetProperty("execution-config", out var exec) && exec.ValueKind == JsonValueKind.Object
            && exec.TryGetProperty("user-config", out var user) && user.ValueKind == JsonValueKind.Object)
        {
            foreach (var p in user.EnumerateObject())
            {
                if (p.Value.ValueKind == JsonValueKind.String)
                {
                    result[p.Name] = p.Value.GetString() ?? "";
                }
            }
        }
        return result;
    }
}

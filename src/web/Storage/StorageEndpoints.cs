using Demo.Web.Infrastructure;
using Demo.Web.Live;

namespace Demo.Web.Storage;

public static class StorageEndpoints
{
    public static void Map(WebApplication app)
    {
        var g = app.MapGroup("/api/storage");

        // the Storage table: one row per episode of a zone (?zone=017 for one zone), writing first, then newest first
        g.MapGet("/episodes", async (string? zone, EpisodeCatalog catalog, CancellationToken ct) =>
        {
            try
            {
                var list = await catalog.ListAsync(string.IsNullOrWhiteSpace(zone) ? null : zone, ct);
                return Results.Ok(new { episodes = list.Rows });
            }
            catch (Exception ex) when (StoreDown(ex, ct))
            {
                return Results.Json(new { code = "store_unreachable" }, statusCode: 503);
            }
        });

        // «Видалити епізод»: the deletion record, then one DELETE of the index the episode lives in now
        g.MapDelete("/episodes/{index}", async (string index, EpisodeCatalog catalog, EventHub hub, CancellationToken ct) =>
        {
            try
            {
                var code = await catalog.DeleteAsync(index, ct);
                if (code == DeleteCodes.Deleted)
                {
                    hub.Publish("storage", new { deleted = index });
                    return Results.Ok(new { code, index });
                }
                return Results.Json(new { code, index }, statusCode: code == DeleteCodes.NotFound ? 404 : 409);
            }
            catch (Exception ex) when (StoreDown(ex, ct))
            {
                return Results.Json(new { code = "store_unreachable", index }, statusCode: 503);
            }
        }).AddEndpointFilter<LoopbackOnly>();

        // «Експортувати»: the header and every document of one closed episode index, streamed as NDJSON
        g.MapGet("/episodes/{index}/export", async (string index, EpisodeCatalog catalog, CancellationToken ct) =>
        {
            try
            {
                var (code, row) = await catalog.PrepareExportAsync(index, ct);
                if (row is null)
                {
                    return Results.Json(new { code, index }, statusCode: code == ExportCodes.NotFound ? 404 : 409);
                }
                var lines = catalog.ExportLinesAsync(row, ct).GetAsyncEnumerator(ct);
                try
                {
                    await lines.MoveNextAsync();
                }
                catch (ExportIndexGoneException)
                {
                    await lines.DisposeAsync();
                    return Results.Json(new { code = ExportCodes.NotFound, index }, statusCode: 404);
                }
                catch
                {
                    await lines.DisposeAsync();
                    throw;
                }
                return Results.Stream(async stream =>
                {
                    await using (lines)
                    {
                        await using var writer = new StreamWriter(stream, new System.Text.UTF8Encoding(false), 16384, leaveOpen: true) { NewLine = "\n" };
                        do
                        {
                            await writer.WriteLineAsync(lines.Current);
                        }
                        while (await lines.MoveNextAsync());
                        await writer.FlushAsync(ct);
                    }
                }, "application/x-ndjson", index + ".ndjson");
            }
            catch (Exception ex) when (StoreDown(ex, ct))
            {
                return Results.Json(new { code = "store_unreachable", index }, statusCode: 503);
            }
        }).AddEndpointFilter<LoopbackOnly>();

        // «Виконати наступний етап зараз»: every closed episode one stage down; answers when the step is done
        g.MapPost("/aging/step", async (AgingRunner runner, CancellationToken ct) =>
        {
            var result = await runner.StepAsync(ct);
            return result is null ? Results.Json(new { code = "busy" }, statusCode: 409) : Results.Ok(result);
        }).AddEndpointFilter<LoopbackOnly>();
    }

    /// <summary>OpenSearch did not answer (or sent something that is not JSON); a client that went away is not that.</summary>
    private static bool StoreDown(Exception ex, CancellationToken ct) =>
        ex is HttpRequestException or System.Text.Json.JsonException || (ex is TaskCanceledException && !ct.IsCancellationRequested);
}

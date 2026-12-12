using System.Text.Json;

namespace Demo.Web.Devices;

public static class DevicesEndpoints
{
    public static void Map(WebApplication app)
    {
        var g = app.MapGroup("/api/devices");

        // the list: ?q=&district=02&zone=017&type=PT-NET&page=0&size=50 (page counts from 0)
        g.MapGet("/", async (string? q, string? district, string? zone, string? type, int? page, int? size, DeviceRegistry registry, CancellationToken ct) =>
        {
            try
            {
                return Results.Ok(await registry.QueryAsync(q, district, zone, type, page ?? 0, size ?? DeviceRegistry.DefaultPageSize, ct));
            }
            catch (Exception ex) when (StoreDown(ex, ct))
            {
                return Results.Json(new { code = "store_unreachable" }, statusCode: 503);
            }
        });

        g.MapGet("/places", async (DeviceRegistry registry, CancellationToken ct) =>
        {
            try
            {
                return Results.Ok(await registry.PlacesAsync(ct));
            }
            catch (Exception ex) when (StoreDown(ex, ct))
            {
                return Results.Json(new { code = "store_unreachable" }, statusCode: 503);
            }
        });
    }

    /// <summary>OpenSearch did not answer (or sent something that is not JSON); a client that went away is not that.</summary>
    private static bool StoreDown(Exception ex, CancellationToken ct) =>
        ex is HttpRequestException or JsonException || (ex is TaskCanceledException && !ct.IsCancellationRequested);
}

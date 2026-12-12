using System.Text.Json;
using Demo.Web.Infrastructure;

namespace Demo.Web.Incidents;

/// <summary>The body of the manual closing: why the dispatcher closes the incident.</summary>
public sealed record CloseRequest(string? Reason);

public static class IncidentEndpoints
{
    public static void Map(WebApplication app)
    {
        var g = app.MapGroup("/api/incidents");

        // the list: open ones first; ?zone=017&status=OPEN&district=02&limit=
        g.MapGet("/", async (string? zone, string? status, string? district, int? limit, IncidentStore store, CancellationToken ct) =>
        {
            try
            {
                return Results.Ok(await store.ListAsync(zone, status, district, limit, ct));
            }
            catch (Exception ex) when (StoreDown(ex, ct))
            {
                return Results.Json(new { code = "store_unreachable" }, statusCode: 503);
            }
        });

        g.MapGet("/{incidentId}", async (string incidentId, IncidentStore store, CancellationToken ct) =>
        {
            try
            {
                return await store.GetAsync(incidentId, ct) is { } doc ? Results.Ok(doc) : Results.Json(new { code = "not_found" }, statusCode: 404);
            }
            catch (Exception ex) when (StoreDown(ex, ct))
            {
                return Results.Json(new { code = "store_unreachable" }, statusCode: 503);
            }
        });

        // what the storage holds for one window of the incident's zone, at the level the window had (contract 8)
        g.MapGet("/{incidentId}/windows/{windowStart:long}", async (string incidentId, long windowStart, HttpContext http, CancellationToken ct) =>
        {
            try
            {
                // taken from the container here, so the routes of the list and the closing build without it
                var windows = http.RequestServices.GetRequiredService<WindowProvenance>();
                return await windows.AnswerAsync(incidentId, windowStart, ct) is { } answer ? Results.Ok(answer) : Results.Json(new { code = "not_found" }, statusCode: 404);
            }
            catch (Exception ex) when (StoreDown(ex, ct))
            {
                return Results.Json(new { code = "store_unreachable" }, statusCode: 503);
            }
        });

        // «Закрити інцидент»: one message to the zone-watch topic; the screen changes when the incident document does
        g.MapPost("/{incidentId}/close", async (string incidentId, HttpContext http, IncidentStore store, IncidentCommands commands, CancellationToken ct) =>
        {
            CloseRequest? body;
            try
            {
                body = await http.Request.ReadFromJsonAsync<CloseRequest>(ct);
            }
            catch (Exception ex) when (ex is JsonException or InvalidOperationException)
            {
                body = null;
            }
            if (body?.Reason is not { } reason || !IncidentCloseReasons.All.Contains(reason))
            {
                return Results.Json(new { code = "bad_reason" }, statusCode: 400);
            }
            try
            {
                if (await store.GetAsync(incidentId, ct) is not { } doc)
                {
                    return Results.Json(new { code = "not_found" }, statusCode: 404);
                }
                if (IncidentStore.Str(doc, "status") == IncidentStatuses.Closed)
                {
                    return Results.Json(new { code = "already_closed" }, statusCode: 409);
                }
                await commands.SendCloseAsync(IncidentStore.Str(doc, "zoneId") ?? "", incidentId, reason, ct);
                return Results.Json(new { code = "sent" }, statusCode: 202);
            }
            catch (BrokerUnreachableException)
            {
                return Results.Json(new { code = "broker_unreachable" }, statusCode: 503);
            }
            catch (Exception ex) when (StoreDown(ex, ct))
            {
                return Results.Json(new { code = "store_unreachable" }, statusCode: 503);
            }
        }).AddEndpointFilter<LoopbackOnly>();
    }

    /// <summary>OpenSearch did not answer (or sent something that is not JSON); a client that went away is not that.</summary>
    private static bool StoreDown(Exception ex, CancellationToken ct) =>
        ex is HttpRequestException or JsonException || (ex is TaskCanceledException && !ct.IsCancellationRequested);
}

using Demo.Web.Infrastructure;
using Demo.Web.Scenario;

namespace Demo.Web.Settings;

public static class SettingsEndpoints
{
    public static void Map(WebApplication app)
    {
        var g = app.MapGroup("/api/settings");

        // the level settings as the next job submission will pass them; error codes when the file was rejected; the
        // settings of the running job (null while none runs or its parameters are not read yet)
        g.MapGet("/level", (LevelSettingsStore store) =>
        {
            var r = store.Read();
            var running = store.RunningSettings;
            return Results.Ok(new { found = r.Found, errors = r.Errors, settings = r.Settings, jobKeys = r.Settings.JobKeys(), running });
        });

        // the form's Apply: the body has the file's layout; checked, written and passed to a new job submission
        g.MapPost("/level", async (HttpRequest request, ScenarioService scenario, CancellationToken ct) =>
        {
            using var reader = new StreamReader(request.Body);
            var read = LevelSettingsFile.Parse(await reader.ReadToEndAsync(ct));
            if (!read.Valid)
            {
                return Results.BadRequest(new { code = "invalid_settings", errors = read.Errors });
            }
            var result = await scenario.ApplyLevelSettingsAsync(read.Settings, ct);
            return result.State == ActionStates.Error ? Results.Json(result, statusCode: 409) : Results.Ok(result);
        }).AddEndpointFilter<LoopbackOnly>();
    }
}

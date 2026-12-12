using System.Net;

namespace Demo.Web.Infrastructure;

/// <summary>
/// The web app has no authentication: its Stand card and API start scripts and docker compose, and write
/// to OpenSearch and the app's memory. It therefore answers only loopback callers. <see cref="Gate"/> is the
/// app-wide middleware (pages, the Blazor circuit, static files and the API); the endpoint filter stays on
/// the state-changing API calls as a second check. A non-loopback caller gets 403, so the app stays local even
/// if it is bound to another address by mistake.
/// </summary>
public sealed class LoopbackOnly : IEndpointFilter
{
    internal static bool IsLoopback(IPAddress? remote)
    {
        if (remote is null)
        {
            return false;
        }
        if (remote.IsIPv4MappedToIPv6)
        {
            remote = remote.MapToIPv4();
        }
        return IPAddress.IsLoopback(remote);
    }

    private static IResult Forbidden() =>
        Results.Json(new { code = "loopback_only" }, statusCode: StatusCodes.Status403Forbidden);

    /// <summary>App-wide middleware: registered first, before any page, hub or endpoint.</summary>
    public static Task Gate(HttpContext context, RequestDelegate next) =>
        IsLoopback(context.Connection.RemoteIpAddress) ? next(context) : Forbidden().ExecuteAsync(context);

    public ValueTask<object?> InvokeAsync(EndpointFilterInvocationContext context, EndpointFilterDelegate next) =>
        IsLoopback(context.HttpContext.Connection.RemoteIpAddress)
            ? next(context)
            : ValueTask.FromResult<object?>(Forbidden());
}

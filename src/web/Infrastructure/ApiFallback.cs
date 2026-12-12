namespace Demo.Web.Infrastructure;

/// <summary>
/// An address under /api that no endpoint serves answers 404. Without it the page catch-all
/// (/{*path:nonfile}) takes the request and answers 200 with the not-found page.
/// </summary>
public static class ApiFallback
{
    public static void Map(IEndpointRouteBuilder app) => app.Map("/api/{**rest}", () => Results.NotFound());
}

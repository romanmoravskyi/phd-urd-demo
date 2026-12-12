using System.Net;
using Demo.Web.Infrastructure;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.TestHost;
using Xunit;

namespace Demo.Web.Tests;

/// <summary>
/// Unknown /api addresses answer 404; known API routes and page routes keep answering 200.
/// </summary>
public sealed class ApiFallbackTests
{
    private static async Task<WebApplication> StartAsync()
    {
        var builder = WebApplication.CreateBuilder();
        builder.WebHost.UseTestServer();
        var app = builder.Build();
        app.MapGet("/api/storage/episodes", () => Results.Ok());
        ApiFallback.Map(app);
        // the same template as the not-found page
        app.MapGet("/{*path:nonfile}", () => Results.Text("page"));
        await app.StartAsync();
        return app;
    }

    [Theory]
    [InlineData("/api/nope", HttpStatusCode.NotFound)]
    [InlineData("/api/storage/nope", HttpStatusCode.NotFound)]
    [InlineData("/api", HttpStatusCode.NotFound)]
    [InlineData("/api/storage/episodes", HttpStatusCode.OK)]
    [InlineData("/no-such-page", HttpStatusCode.OK)]
    [InlineData("/apiary", HttpStatusCode.OK)]
    public async Task OnlyApiAddressesFallThroughTo404(string path, HttpStatusCode expected)
    {
        await using var app = await StartAsync();
        using var client = app.GetTestClient();
        using var response = await client.GetAsync(new Uri(path, UriKind.Relative));
        Assert.Equal(expected, response.StatusCode);
    }
}

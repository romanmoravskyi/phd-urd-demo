using System.Net;
using Demo.Web.Infrastructure;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace Demo.Web.Tests;

public sealed class LoopbackOnlyTests
{
    [Theory]
    [InlineData("127.0.0.1")]
    [InlineData("127.0.0.2")]
    [InlineData("::1")]
    [InlineData("::ffff:127.0.0.1")]
    public void LoopbackAddressesPass(string address) => Assert.True(LoopbackOnly.IsLoopback(IPAddress.Parse(address)));

    [Theory]
    [InlineData("0.0.0.0")]
    [InlineData("10.0.0.5")]
    [InlineData("192.168.1.20")]
    [InlineData("::ffff:192.168.1.20")]
    [InlineData("fe80::1")]
    public void OtherAddressesFail(string address) => Assert.False(LoopbackOnly.IsLoopback(IPAddress.Parse(address)));

    [Fact]
    public void MissingAddressFails() => Assert.False(LoopbackOnly.IsLoopback(null));

    private static async Task<(bool Called, int Status)> Invoke(string? remote)
    {
        var http = new DefaultHttpContext { RequestServices = new ServiceCollection().AddLogging().BuildServiceProvider() };
        http.Connection.RemoteIpAddress = remote is null ? null : IPAddress.Parse(remote);
        http.Response.Body = new MemoryStream();
        var called = false;
        var result = await new LoopbackOnly().InvokeAsync(new DefaultEndpointFilterInvocationContext(http), _ =>
        {
            called = true;
            return ValueTask.FromResult<object?>(Results.Ok());
        });
        if (result is IResult r)
        {
            await r.ExecuteAsync(http);
        }
        return (called, http.Response.StatusCode);
    }

    [Fact]
    public async Task LoopbackRequestReachesTheHandler()
    {
        var (called, status) = await Invoke("127.0.0.1");
        Assert.True(called);
        Assert.Equal(200, status);
    }

    private static async Task<(bool Called, int Status)> InvokeGate(string? remote, string path)
    {
        var http = new DefaultHttpContext { RequestServices = new ServiceCollection().AddLogging().BuildServiceProvider() };
        http.Connection.RemoteIpAddress = remote is null ? null : IPAddress.Parse(remote);
        http.Request.Path = path;
        http.Response.Body = new MemoryStream();
        var called = false;
        await LoopbackOnly.Gate(http, _ =>
        {
            called = true;
            return Task.CompletedTask;
        });
        return (called, http.Response.StatusCode);
    }

    [Theory]
    [InlineData("127.0.0.1", "/settings")]
    [InlineData("::1", "/_blazor")]
    [InlineData("::ffff:127.0.0.1", "/api/devices")]
    public async Task GatePassesLoopbackOnEveryPath(string remote, string path)
    {
        var (called, status) = await InvokeGate(remote, path);
        Assert.True(called);
        Assert.Equal(200, status);
    }

    [Theory]
    [InlineData("192.168.1.20", "/settings")]
    [InlineData("192.168.1.20", "/_blazor")]
    [InlineData("10.0.0.5", "/")]
    [InlineData("10.0.0.5", "/api/scenario/reset")]
    [InlineData("10.0.0.5", "/api/settings/level")]
    [InlineData(null, "/settings")]
    public async Task GateRejectsRemoteOnEveryPath(string? remote, string path)
    {
        var (called, status) = await InvokeGate(remote, path);
        Assert.False(called);
        Assert.Equal(403, status);
    }

    [Fact]
    public void EveryWritingEndpointCarriesTheFilter()
    {
        // rule 6: an endpoint that runs a script, calls docker or writes data keeps the second check
        var web = Path.Combine(TestHelpers.RepoRoot(), "src", "web");
        var found = 0;
        foreach (var file in Directory.GetFiles(web, "*Endpoints.cs", SearchOption.AllDirectories))
        {
            var code = File.ReadAllText(file);
            foreach (var verb in new[] { "MapPost(", "MapPut(", "MapDelete(" })
            {
                for (var at = code.IndexOf(verb, StringComparison.Ordinal); at >= 0; at = code.IndexOf(verb, at + 1, StringComparison.Ordinal))
                {
                    found++;
                    // the endpoint's text runs to the next mapping or the end of the file
                    var next = code.IndexOf(".Map", at + verb.Length, StringComparison.Ordinal);
                    var text = next < 0 ? code[at..] : code[at..next];
                    Assert.Contains(".AddEndpointFilter<LoopbackOnly>()", text, StringComparison.Ordinal);
                }
            }
        }
        Assert.True(found >= 2);
        Assert.Contains("MapPost(\"/level\"", File.ReadAllText(Path.Combine(web, "Settings", "SettingsEndpoints.cs")), StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("192.168.1.20")]
    [InlineData(null)]
    public async Task RemoteRequestGets403(string? remote)
    {
        var (called, status) = await Invoke(remote);
        Assert.False(called);
        Assert.Equal(403, status);
    }
}

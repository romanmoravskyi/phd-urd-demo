using Demo.Web;
using Demo.Web.Components;
using Demo.Web.Devices;
using Demo.Web.I18n;
using Demo.Web.Incidents;
using Demo.Web.Infrastructure;
using Demo.Web.Live;
using Demo.Web.Scenario;
using Demo.Web.Settings;
using Demo.Web.Storage;
using Demo.Web.SystemView;
using Microsoft.AspNetCore.Components.Web;
using Microsoft.Extensions.Options;
using Microsoft.FluentUI.AspNetCore.Components;

var builder = WebApplication.CreateBuilder(args);
// listen on 127.0.0.1:8090 unless ASPNETCORE_URLS or --urls names another address (the launch profile sets none, so both reach here)
if (builder.Configuration["urls"] is null && builder.Configuration["ASPNETCORE_URLS"] is null)
{
    builder.WebHost.UseUrls("http://127.0.0.1:8090");
}
// package and framework static files come from the build manifest whatever the environment (dotnet run is Production here)
builder.WebHost.UseStaticWebAssets();

builder.Services.Configure<DemoOptions>(builder.Configuration.GetSection("Demo"));
builder.Services.ConfigureHttpJsonOptions(o => o.SerializerOptions.PropertyNamingPolicy = System.Text.Json.JsonNamingPolicy.CamelCase);
builder.Services.AddOpenApi();

// the Blazor Server front end with the Fluent UI components
builder.Services.AddRazorComponents().AddInteractiveServerComponents();
builder.Services.AddFluentUIComponents();
builder.Services.AddSingleton<Translations>();
builder.Services.AddScoped<LangState>();
builder.Services.AddScoped<UiSession>();
builder.Services.AddScoped<ProfileState>();

builder.Services.AddHttpClient<IOpenSearchClient, OpenSearchClient>((sp, c) =>
{
    c.BaseAddress = new Uri(sp.GetRequiredService<IOptions<DemoOptions>>().Value.OpenSearchUrl);
    c.Timeout = TimeSpan.FromSeconds(15);
});
builder.Services.AddHttpClient<IFlinkClient, FlinkClient>((sp, c) =>
{
    c.BaseAddress = new Uri(sp.GetRequiredService<IOptions<DemoOptions>>().Value.FlinkRestUrl);
    c.Timeout = TimeSpan.FromSeconds(5);
});
builder.Services.AddHttpClient<IPrometheusClient, PrometheusClient>((sp, c) =>
{
    c.BaseAddress = new Uri(sp.GetRequiredService<IOptions<DemoOptions>>().Value.PrometheusUrl);
    c.Timeout = TimeSpan.FromSeconds(5);
});
builder.Services.AddHttpClient<IToxiproxyClient, ToxiproxyClient>((sp, c) =>
{
    c.BaseAddress = new Uri(sp.GetRequiredService<IOptions<DemoOptions>>().Value.ToxiproxyUrl);
    c.Timeout = TimeSpan.FromSeconds(5);
});
builder.Services.AddSingleton<IProcessRunner, ProcessRunner>();
// the Storage page: the same typed client under its index-level interface
builder.Services.AddTransient<IOpenSearchAdmin>(sp => sp.GetRequiredService<IOpenSearchClient>() as IOpenSearchAdmin
    ?? throw new InvalidOperationException("the OpenSearch client has no index-level calls"));
builder.Services.AddSingleton<EpisodeCatalog>();
builder.Services.AddSingleton<AgingRunner>();
// the incidents of the sealing step: reads of water-incidents, the five-second look, the manual closing on Kafka
builder.Services.AddSingleton<IncidentStore>();
builder.Services.AddSingleton<WindowProvenance>();
// the device registry and the last readings of devices
builder.Services.AddSingleton<ZoneWindows>();
builder.Services.AddSingleton<DeviceRegistry>();
builder.Services.AddSingleton<IKafkaJsonProducer, KafkaJsonProducer>();
builder.Services.AddSingleton<IncidentCommands>();
builder.Services.AddSingleton<IncidentPoller>();
builder.Services.AddHostedService(sp => sp.GetRequiredService<IncidentPoller>());

builder.Services.AddSingleton<EventHub>();
builder.Services.AddSingleton<Timeline>();
builder.Services.AddSingleton<LevelLog>();
builder.Services.AddSingleton<ZoneLevelLog>();
builder.Services.AddSingleton<SignalHistory>();
builder.Services.AddSingleton<LevelSettingsStore>();
builder.Services.AddSingleton<SystemState>();
builder.Services.AddSingleton<ScenarioConfig>();
builder.Services.AddSingleton<AlertFeedGate>();
builder.Services.AddSingleton<ScenarioService>();
builder.Services.AddSingleton<StatusPoller>();
builder.Services.AddHostedService(sp => sp.GetRequiredService<StatusPoller>());
builder.Services.AddHostedService<KafkaZoneLevelConsumer>();
// the state of the live scenario, from the generator's answers on the scenario-state topic
builder.Services.AddSingleton<ScenarioStateConsumer>();
builder.Services.AddHostedService(sp => sp.GetRequiredService<ScenarioStateConsumer>());
// the reading stream after a web app restart, from the growth of the readings topic
builder.Services.AddSingleton<GeneratorProbe>();
builder.Services.AddHostedService(sp => sp.GetRequiredService<GeneratorProbe>());

var app = builder.Build();

// no authentication anywhere: every request (pages, Blazor circuit, API) must come from loopback
app.Use(LoopbackOnly.Gate);
app.MapOpenApi();
app.MapStaticAssets();
app.UseAntiforgery();

// the JSON API: used by the scripts and the pages' own lookups
SystemEndpoints.Map(app);
LevelsEndpoints.Map(app);
SettingsEndpoints.Map(app);
ScenarioEndpoints.Map(app);
StorageEndpoints.Map(app);
IncidentEndpoints.Map(app);
DevicesEndpoints.Map(app);
// an unknown /api address is a 404, never the not-found page
ApiFallback.Map(app);

app.MapRazorComponents<App>().AddInteractiveServerRenderMode();

app.Run();

public partial class Program;

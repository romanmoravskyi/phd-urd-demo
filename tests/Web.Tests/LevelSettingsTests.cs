using System.Diagnostics;
using Demo.Web.Live;
using Demo.Web.Scenario;
using Demo.Web.Settings;
using Xunit;

namespace Demo.Web.Tests;

/// <summary>config/level-settings.json: the committed defaults, the checks, the job keys and the two readers (web app, Submit-Job.ps1).</summary>
public sealed class LevelSettingsTests
{
    private static string RepoFile(params string[] parts) => Path.Combine([TestHelpers.RepoRoot(), .. parts]);

    [Fact]
    public void TheCommittedFileHoldsTheShowDefaults()
    {
        var r = LevelSettingsFile.Load(RepoFile("config", "level-settings.json"));
        Assert.True(r.Found);
        Assert.True(r.Valid, string.Join(", ", r.Errors));
        Assert.Equal(LevelSettings.Default.JobKeys(), r.Settings.JobKeys());
    }

    [Fact]
    public void DefaultsGiveTheControllerKeysOfTheShow()
    {
        var k = LevelSettings.Default.JobKeys();
        Assert.Equal("backpressure", k["control.source.type"]);
        Assert.Equal("0.3", k["control.backpressure.toSummary"]);
        Assert.Equal("0.8", k["control.backpressure.toNone"]);
        Assert.Equal("5000", k["control.poll.ms"]);
        Assert.Equal("2", k["control.escalate.polls"]);
        Assert.Equal("3", k["control.cooldown.polls"]);
        Assert.Equal("0s:DETAILED", k["control.schedule"]);
        Assert.Equal("0.6", k["control.cpu.toSummary"]);
        Assert.Equal("0.75", k["control.heap.toNone"]);
    }

    [Fact]
    public void DefaultsGiveTheZoneKeysOfTheContract()
    {
        var k = LevelSettings.Default.JobKeys();
        Assert.Equal("5", k["level.zones.maxDetailed"]);
        Assert.Equal("15", k["water.rule.dropPct"]);
        Assert.Equal("30", k["water.rule.flowRisePct"]);
        Assert.Equal("3", k["water.rule.minSensorsDropped"]);
        Assert.Equal("20", k["water.rule.sensorDeviationPct"]);
        Assert.Equal("2", k["water.rule.consecutiveWindows"]);
        Assert.Equal("3", k["water.rule.cleanWindows"]);
    }

    [Fact]
    public void TheZoneBlockIsReadFieldByFieldAndAMissingFieldTakesItsDefault()
    {
        var r = LevelSettingsFile.Parse("""{"zones":{"maxDetailed":1,"cleanWindows":10}}""");
        Assert.True(r.Valid);
        Assert.Equal(new ZoneSettings(1, 15, 30, 3, 20, 2, 10), r.Settings.Zones);
    }

    [Theory]
    [InlineData("""{"zones":{"maxDetailed":0}}""", "zones.maxDetailed")]
    [InlineData("""{"zones":{"maxDetailed":61}}""", "zones.maxDetailed")]
    [InlineData("""{"zones":{"dropPct":0}}""", "zones.dropPct")]
    [InlineData("""{"zones":{"flowRisePct":101}}""", "zones.flowRisePct")]
    [InlineData("""{"zones":{"sensorDeviationPct":-5}}""", "zones.sensorDeviationPct")]
    [InlineData("""{"zones":{"minSensorsDropped":11}}""", "zones.minSensorsDropped")]
    [InlineData("""{"zones":{"consecutiveWindows":0}}""", "zones.consecutiveWindows")]
    [InlineData("""{"zones":{"cleanWindows":11}}""", "zones.cleanWindows")]
    public void AZoneFieldOutsideItsLimitsRejectsTheFile(string json, string error)
    {
        var r = LevelSettingsFile.Parse(json);
        Assert.Contains(error, r.Errors);
        Assert.Same(LevelSettings.Default, r.Settings);
    }

    [Fact]
    public void TheLimitsThemselvesPass()
    {
        Assert.True(LevelSettingsFile.Parse("""{"zones":{"maxDetailed":1,"dropPct":1,"flowRisePct":100,"minSensorsDropped":10,"sensorDeviationPct":100,"consecutiveWindows":10,"cleanWindows":1}}""").Valid);
        Assert.True(LevelSettingsFile.Parse("""{"zones":{"maxDetailed":60}}""").Valid);
    }

    [Fact]
    public void SerializeKeepsTheFieldsItDoesNotKnow()
    {
        var existing = """{"mode":"cpu","note":{"by":"hand","n":[1,2]},"zones":{"maxDetailed":2,"reopenAfter":4},"label":"keep"}""";
        var text = LevelSettingsFile.Serialize(LevelSettings.Default with { Zones = ZoneSettings.Default with { MaxDetailed = 7 } }, existing);
        var read = LevelSettingsFile.Parse(text);
        Assert.True(read.Valid);
        Assert.Equal(7, read.Settings.Zones.MaxDetailed);
        using var doc = System.Text.Json.JsonDocument.Parse(text);
        Assert.Equal("keep", doc.RootElement.GetProperty("label").GetString());
        Assert.Equal("hand", doc.RootElement.GetProperty("note").GetProperty("by").GetString());
        Assert.Equal(4, doc.RootElement.GetProperty("zones").GetProperty("reopenAfter").GetInt32());
        // known fields come from the settings, never from the old text
        Assert.Equal("backpressure", doc.RootElement.GetProperty("mode").GetString());
        // an unreadable or missing old file adds nothing
        Assert.Equal(LevelSettingsFile.Serialize(LevelSettings.Default), LevelSettingsFile.Serialize(LevelSettings.Default, "{ not json"));
    }

    [Fact]
    public async Task TheStoreWritesOverAFileWithoutLosingItsUnknownFields()
    {
        var store = new LevelSettingsStore(TestHelpers.Options());
        Directory.CreateDirectory(Path.GetDirectoryName(store.Path)!);
        await File.WriteAllTextAsync(store.Path, """{"mode":"cpu","reopenAfter":9}""");
        await store.WriteAsync(LevelSettings.Default, CancellationToken.None);
        Assert.Contains("\"reopenAfter\": 9", await File.ReadAllTextAsync(store.Path), StringComparison.Ordinal);
        Assert.True(store.Read().Valid);
    }

    /// <summary>The keys Submit-Job.ps1 builds for a file, read through its -PrintKeys switch (nothing is built or submitted).</summary>
    private static Dictionary<string, string> ScriptKeys(string settingsFile)
    {
        var info = new ProcessStartInfo(OperatingSystem.IsWindows() ? "powershell" : "pwsh") { RedirectStandardOutput = true, RedirectStandardError = true };
        foreach (var a in new[] { "-NoProfile", "-ExecutionPolicy", "Bypass", "-File", RepoFile("scripts", "Submit-Job.ps1"), "-PrintKeys", "-LevelSettings", settingsFile })
        {
            info.ArgumentList.Add(a);
        }
        using var p = Process.Start(info)!;
        var output = p.StandardOutput.ReadToEnd();
        var error = p.StandardError.ReadToEnd();
        p.WaitForExit();
        Assert.True(p.ExitCode == 0, error);
        return output.Split('\n', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)
            .Where(l => l.StartsWith("control.", StringComparison.Ordinal) || l.StartsWith("level.zones.", StringComparison.Ordinal) || l.StartsWith("water.rule.", StringComparison.Ordinal))
            .Select(l => l.Split('=', 2)).ToDictionary(kv => kv[0], kv => kv[1]);
    }

    [Fact]
    public void TheScriptAndJobKeysGiveTheSameKeysForTheirSharedFields()
    {
        var cases = new[]
        {
            LevelSettings.Default,
            LevelSettings.Default with
            {
                Mode = LevelSettings.ModeScheduled,
                Schedule = [new LevelStep(0, Levels.Detailed), new LevelStep(3, Levels.Summary)],
                Backpressure = new ThresholdPair(0.35, 0.9),
                PollSeconds = 7,
                Zones = new ZoneSettings(1, 25, 40, 2, 30, 4, 6)
            }
        };
        foreach (var settings in cases)
        {
            var file = Path.Combine(TestHelpers.TempRoot(), $"keys-{Guid.NewGuid():N}.json");
            Directory.CreateDirectory(Path.GetDirectoryName(file)!);
            File.WriteAllText(file, LevelSettingsFile.Serialize(settings));
            var script = ScriptKeys(file);
            foreach (var (key, value) in settings.JobKeys())
            {
                Assert.True(script.TryGetValue(key, out var got), $"the script gives no {key}");
                Assert.Equal(value, got);
            }
        }
    }

    [Theory]
    [InlineData("""{"zones":{"maxDetailed":61}}""")]
    [InlineData("""{"zones":{"cleanWindows":0}}""")]
    [InlineData("""{"zones":{"dropPct":1.5}}""")]
    public void TheScriptRefusesAZoneFieldTheFormWouldRefuse(string json)
    {
        var file = Path.Combine(TestHelpers.TempRoot(), $"bad-{Guid.NewGuid():N}.json");
        Directory.CreateDirectory(Path.GetDirectoryName(file)!);
        File.WriteAllText(file, json);
        Assert.ThrowsAny<Exception>(() => ScriptKeys(file));
    }

    [Fact]
    public void ScheduleBecomesSecondsFromTheJobStart()
    {
        var s = LevelSettings.Default with
        {
            Mode = LevelSettings.ModeScheduled,
            Schedule = [new LevelStep(0, Levels.Detailed), new LevelStep(3, Levels.Summary), new LevelStep(6, Levels.None)]
        };
        Assert.Empty(s.Validate());
        Assert.Equal("0s:DETAILED,180s:SUMMARY,360s:NONE", s.JobKeys()["control.schedule"]);
    }

    [Theory]
    [InlineData("""{"backpressure":{"toSummary":0.8,"toNone":0.8}}""", "backpressure.order")]
    [InlineData("""{"cpu":{"toSummary":0.5,"toNone":1.2}}""", "cpu.range")]
    [InlineData("""{"heap":{"toSummary":-0.1}}""", "heap.range")]
    [InlineData("""{"mode":"busy"}""", "mode")]
    [InlineData("""{"schedule":[]}""", "schedule.empty")]
    [InlineData("""{"schedule":[{"atMin":1,"level":"DETAILED"}]}""", "schedule.firstNotZero")]
    [InlineData("""{"schedule":[{"atMin":0,"level":"DETAILED"},{"atMin":3,"level":"NONE"},{"atMin":3,"level":"SUMMARY"}]}""", "schedule.notIncreasing")]
    [InlineData("""{"schedule":[{"atMin":0,"level":"FULL"}]}""", "schedule.level")]
    [InlineData("""{"pollSeconds":0}""", "pollSeconds")]
    [InlineData("""{"escalatePolls":11}""", "escalatePolls")]
    [InlineData("""{"cooldownPolls":21}""", "cooldownPolls")]
    [InlineData("""{"mode":""", "json")]
    public void ARejectedFileGivesTheDefaultsAndTheReason(string json, string error)
    {
        var r = LevelSettingsFile.Parse(json);
        Assert.Contains(error, r.Errors);
        Assert.Same(LevelSettings.Default, r.Settings);
    }

    [Fact]
    public void AMissingFieldTakesItsDefault()
    {
        var r = LevelSettingsFile.Parse("""{"mode":"scheduled","backpressure":{"toNone":0.9},"schedule":[{"atMin":0,"level":"summary"}]}""");
        Assert.True(r.Valid);
        Assert.Equal(LevelSettings.ModeScheduled, r.Settings.Mode);
        Assert.Equal(0.30, r.Settings.Backpressure.ToSummary);
        Assert.Equal(0.90, r.Settings.Backpressure.ToNone);
        Assert.Equal("0s:SUMMARY", r.Settings.ScheduleKey());
        Assert.Equal(5, r.Settings.PollSeconds);
    }

    [Fact]
    public void WithoutTheFileTheDefaultsHold()
    {
        var r = LevelSettingsFile.Load(Path.Combine(TestHelpers.TempRoot(), "level-settings.json"));
        Assert.False(r.Found);
        Assert.True(r.Valid);
        Assert.Same(LevelSettings.Default, r.Settings);
    }

    [Fact]
    public void TheStoreReadsTheConfiguredFile()
    {
        var opts = TestHelpers.Options();
        var store = new LevelSettingsStore(opts);
        Directory.CreateDirectory(Path.GetDirectoryName(store.Path)!);
        File.WriteAllText(store.Path, """{"mode":"cpu","cpu":{"toSummary":0.5,"toNone":0.7}}""");
        Assert.Equal(LevelSettings.ModeCpu, store.Current.Mode);
        Assert.Equal(new ThresholdPair(0.5, 0.7), store.Current.ThresholdsFor(LevelSettings.ModeCpu));
        Assert.Null(store.Current.ThresholdsFor(LevelSettings.ModeScheduled));
    }

    [Fact]
    public void TheScenarioTakesItsControlSourceFromTheLevelSettings()
    {
        var opts = TestHelpers.Options();
        var path = opts.Value.ResolvePath(opts.Value.LevelSettingsFile);
        Directory.CreateDirectory(Path.GetDirectoryName(path)!);
        File.WriteAllText(path, """{"mode":"scheduled"}""");
        Assert.Equal("scheduled", new ScenarioConfig(opts).Load().ControlSource);
    }

    [Fact]
    public void TheScenarioFileHasNoLevelBlock()
    {
        var text = File.ReadAllText(RepoFile("scenarios", "water-incident.json"));
        Assert.DoesNotContain("\"level\"", text, StringComparison.Ordinal);
    }

    [Fact]
    public void TheScriptsDefaultToTheWaterNetwork()
    {
        // contract 9.3: the seven places that name the default scenario file
        foreach (var name in new[] { "Submit-Job.ps1", "Start-Generator.ps1", "Set-Slowdown.ps1", "Reset-Demo.ps1" })
        {
            var script = File.ReadAllText(RepoFile("scripts", name));
            Assert.Contains("'scenarios/water-incident.json'", script, StringComparison.Ordinal);
            Assert.DoesNotContain("meter-alert.json", script, StringComparison.Ordinal);
        }
        Assert.Equal("scenarios/water-incident.json", new DemoOptions().ScenarioFile);
        Assert.Contains("\"scenarios/water-incident.json\"", File.ReadAllText(RepoFile("src", "web", "appsettings.json")), StringComparison.Ordinal);
        Assert.Contains("$values['job.type'] = 'water-network'", File.ReadAllText(RepoFile("scripts", "Submit-Job.ps1")), StringComparison.Ordinal);
        var reset = File.ReadAllText(RepoFile("scripts", "Reset-Demo.ps1"));
        Assert.Contains("'URD-water-network-*'", reset, StringComparison.Ordinal);
        Assert.DoesNotContain("/api/sensors", reset, StringComparison.Ordinal);
    }

    [Fact]
    public void SubmitJobReadsTheFileIntoTheSameKeys()
    {
        // the script maps the file itself (PowerShell cannot call this class); keep the two spellings together
        var script = File.ReadAllText(RepoFile("scripts", "Submit-Job.ps1"));
        Assert.Contains("config/level-settings.json", script, StringComparison.Ordinal);
        foreach (var key in new[] { "control.source.type", "control.schedule", "control.poll.ms", "control.escalate.polls", "control.cooldown.polls" })
        {
            Assert.Contains($"'{key}'", script, StringComparison.Ordinal);
        }
        Assert.Contains("\"control.$signal.toSummary\"", script, StringComparison.Ordinal);
        Assert.Contains("\"control.$signal.toNone\"", script, StringComparison.Ordinal);
        Assert.DoesNotContain("$sc.level", script, StringComparison.Ordinal);
        foreach (var key in new[] { "level.zones.maxDetailed", "water.rule.dropPct", "water.rule.flowRisePct", "water.rule.minSensorsDropped", "water.rule.sensorDeviationPct", "water.rule.consecutiveWindows", "water.rule.cleanWindows" })
        {
            Assert.Contains($"'{key}'", script, StringComparison.Ordinal);
        }
    }

    [Fact]
    public void TheWebAppNoLongerKeepsItsOwnBackpressureThreshold()
    {
        var text = File.ReadAllText(RepoFile("src", "web", "appsettings.json"));
        Assert.DoesNotContain("BackpressureHighThreshold", text, StringComparison.Ordinal);
        Assert.Contains("provenance_control_source", new DemoOptions().BackpressureMetricQuery, StringComparison.Ordinal);
    }

    [Fact]
    public void TheBackpressureQueryLeavesOutExactlyTheUnprobedTasks()
    {
        // contract 9.1: the full source name, never the zone-watch substring (the window task carries zone_watch_kafka_sink)
        var query = new DemoOptions().BackpressureMetricQuery;
        Assert.Contains("(provenance_control_source|zone_watch_kafka_source|zone_level_combiner)", query, StringComparison.Ordinal);
        Assert.DoesNotContain("zone_watch.*", query, StringComparison.Ordinal);
        var json = File.ReadAllText(RepoFile("src", "web", "appsettings.json"));
        Assert.Contains("(provenance_control_source|zone_watch_kafka_source|zone_level_combiner)", json, StringComparison.Ordinal);
    }
}

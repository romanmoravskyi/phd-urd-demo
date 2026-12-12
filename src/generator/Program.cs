// demo: the load driver's own workload is removed; the water workload is the only entry point.
try
{
    return await PhD.ProvAging.LoadDriver.Water.WaterProgram.RunAsync(args);
}
catch (Exception ex) when (ex is ArgumentException or FileNotFoundException or InvalidDataException)
{
    Console.Error.WriteLine($"error: {ex.Message}");
    return 2;
}

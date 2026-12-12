// Hand-written ISpecificRecord models mirror the Java-module .avsc contracts. The schema JSON
// and field order are wire contracts: keep them aligned with src/jobs/.../src/main/avro.
namespace PhD.ProvAging.LoadDriver.AvroModels;

using Avro;
using Avro.Specific;

public sealed class SenMLRecord : ISpecificRecord
{
    public static readonly Schema _SCHEMA = Schema.Parse("""
        {"type":"record","name":"SenMLRecord","namespace":"org.romanmoravskyi.phd.usecases.querydemand.model","fields":[{"name":"n","type":["null","string"],"default":null},{"name":"u","type":["null","string"],"default":null},{"name":"v","type":["null","double"],"default":null},{"name":"s","type":["null","double"],"default":null},{"name":"t","type":["null","double"],"default":null},{"name":"bn","type":["null","string"],"default":null},{"name":"bt","type":["null","long"],"default":null},{"name":"bu","type":["null","string"],"default":null},{"name":"bver","type":["null","int"],"default":null}]}
        """);

    public string? n { get; set; }
    public string? u { get; set; }
    public double? v { get; set; }
    public double? s { get; set; }
    public double? t { get; set; }
    public string? bn { get; set; }
    public long? bt { get; set; }
    public string? bu { get; set; }
    public int? bver { get; set; }
    public Schema Schema => _SCHEMA;

    public object Get(int fieldPos) => fieldPos switch
    {
        0 => n!, 1 => u!, 2 => v!, 3 => s!, 4 => t!, 5 => bn!, 6 => bt!, 7 => bu!, 8 => bver!,
        _ => throw new AvroRuntimeException($"Bad index {fieldPos} in Get()")
    };

    public void Put(int fieldPos, object fieldValue)
    {
        switch (fieldPos)
        {
            case 0: n = (string?)fieldValue; break;
            case 1: u = (string?)fieldValue; break;
            case 2: v = fieldValue as double? ?? (fieldValue is double dv ? dv : null); break;
            case 3: s = fieldValue as double? ?? (fieldValue is double ds ? ds : null); break;
            case 4: t = fieldValue as double? ?? (fieldValue is double dt ? dt : null); break;
            case 5: bn = (string?)fieldValue; break;
            case 6: bt = fieldValue as long? ?? (fieldValue is long bl ? bl : null); break;
            case 7: bu = (string?)fieldValue; break;
            case 8: bver = fieldValue as int? ?? (fieldValue is int bi ? bi : null); break;
            default: throw new AvroRuntimeException($"Bad index {fieldPos} in Put()");
        }
    }
}

public sealed class SenMLPack : ISpecificRecord
{
    public static readonly Schema _SCHEMA = Schema.Parse("""
        {"type":"record","name":"SenMLPack","namespace":"org.romanmoravskyi.phd.usecases.querydemand.model","fields":[{"name":"records","type":{"type":"array","items":{"type":"record","name":"SenMLRecord","fields":[{"name":"n","type":["null","string"],"default":null},{"name":"u","type":["null","string"],"default":null},{"name":"v","type":["null","double"],"default":null},{"name":"s","type":["null","double"],"default":null},{"name":"t","type":["null","double"],"default":null},{"name":"bn","type":["null","string"],"default":null},{"name":"bt","type":["null","long"],"default":null},{"name":"bu","type":["null","string"],"default":null},{"name":"bver","type":["null","int"],"default":null}]} }},{"name":"meterId","type":"string"},{"name":"packTimestamp","type":"long"}]}
        """);

    public List<SenMLRecord> records { get; set; } = [];
    public string meterId { get; set; } = string.Empty;
    public long packTimestamp { get; set; }
    public Schema Schema => _SCHEMA;

    public object Get(int fieldPos) => fieldPos switch
    {
        0 => records, 1 => meterId, 2 => packTimestamp,
        _ => throw new AvroRuntimeException($"Bad index {fieldPos} in Get()")
    };

    public void Put(int fieldPos, object fieldValue)
    {
        switch (fieldPos)
        {
            case 0: records = ((IEnumerable<SenMLRecord>)fieldValue).ToList(); break;
            case 1: meterId = (string)fieldValue; break;
            case 2: packTimestamp = (long)fieldValue; break;
            default: throw new AvroRuntimeException($"Bad index {fieldPos} in Put()");
        }
    }
}

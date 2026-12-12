namespace PhD.ProvAging.LoadDriver.Serialization;

using Avro.IO;
using Avro.Reflect;
using Avro.Specific;
using Confluent.Kafka;

// Mirrors the sibling driver's serializer: plain Avro binary with no schema-registry framing.
public sealed class AvroSerializer<TMessage> : ISerializer<TMessage> where TMessage : ISpecificRecord
{
    public byte[] Serialize(TMessage message, SerializationContext context)
    {
        using var stream = new MemoryStream();
        var writer = new ReflectWriter<TMessage>(message.Schema);
        writer.Write(message, new BinaryEncoder(stream));
        return stream.ToArray();
    }
}

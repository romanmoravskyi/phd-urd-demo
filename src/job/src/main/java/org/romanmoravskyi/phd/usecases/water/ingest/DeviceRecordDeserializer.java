package org.romanmoravskyi.phd.usecases.water.ingest;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.romanmoravskyi.phd.usecases.water.model.DeviceRecord;

import java.io.IOException;

/** Reads the JSON message of the topic input.device-registry (contract 3.1). A message that is not valid JSON is skipped. */
public class DeviceRecordDeserializer implements DeserializationSchema<DeviceRecord> {

    private static final long serialVersionUID = 1L;

    private transient ObjectMapper mapper;

    @Override
    public DeviceRecord deserialize(byte[] message) throws IOException {
        if (mapper == null) {
            mapper = new ObjectMapper();
        }
        try {
            DeviceRecord record = mapper.readValue(message, DeviceRecord.class);
            return record == null || record.getDeviceId() == null ? null : record;
        } catch (IOException e) {
            return null;
        }
    }

    @Override
    public boolean isEndOfStream(DeviceRecord nextElement) {
        return false;
    }

    @Override
    public TypeInformation<DeviceRecord> getProducedType() {
        return TypeInformation.of(DeviceRecord.class);
    }
}

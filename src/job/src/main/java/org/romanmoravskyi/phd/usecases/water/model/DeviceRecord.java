package org.romanmoravskyi.phd.usecases.water.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import lombok.Getter;
import lombok.Setter;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;

/** A row of the device registry, the message of the topic input.device-registry (contract 3.1). */
@Getter
@Setter
@JsonIgnoreProperties(ignoreUnknown = true)
public class DeviceRecord implements Serializable {

    private static final long serialVersionUID = 1L;

    private String deviceId;
    private String typeId;
    private String districtId;
    private String zoneId;
    private String sectionId;
    private String serialNumber;
    private String installDate;
    /** In the converted unit of the kind (bar or m3/h). */
    private double calibrationOffset;
    private int version;
    private long validFrom;
    private boolean active;
    private List<MeasurementSpec> measurements = new ArrayList<>();

    public DeviceRecord() {
    }

    /** The measurement of a kind, or null when the device type does not report it. */
    public MeasurementSpec measurement(String kind) {
        if (measurements == null || kind == null) {
            return null;
        }
        for (MeasurementSpec spec : measurements) {
            if (kind.equals(spec.getKind())) {
                return spec;
            }
        }
        return null;
    }
}

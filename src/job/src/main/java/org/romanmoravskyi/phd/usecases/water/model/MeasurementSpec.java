package org.romanmoravskyi.phd.usecases.water.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import lombok.Getter;
import lombok.Setter;

import java.io.Serializable;

/**
 * One measurement a device type reports, nested in {@link DeviceRecord#getMeasurements()} (contract 3.1): the raw
 * unit on the wire, the unit after conversion, the factor and the usable range in the converted unit.
 */
@Getter
@Setter
@JsonIgnoreProperties(ignoreUnknown = true)
public class MeasurementSpec implements Serializable {

    private static final long serialVersionUID = 1L;

    private String kind;
    private String rawUnit;
    private String unit;
    private double factor;
    private double min;
    private double max;

    public MeasurementSpec() {
    }

    public MeasurementSpec(String kind, String rawUnit, String unit, double factor, double min, double max) {
        this.kind = kind;
        this.rawUnit = rawUnit;
        this.unit = unit;
        this.factor = factor;
        this.min = min;
        this.max = max;
    }
}

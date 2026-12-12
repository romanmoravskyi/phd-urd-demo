package org.romanmoravskyi.phd.usecases.water.provenance;

import lombok.Getter;
import lombok.Setter;

import java.io.Serializable;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * One provenance document on its way to the episode router (contract 4): the routing fields and, in
 * {@link #source}, the fields of the document of contract 7.1 to 7.4. The {@code docId} is the {@code _id} of
 * contract 7; it is not repeated in {@code source}.
 */
@Getter
@Setter
public class ProvenanceDocument implements Serializable {

    private static final long serialVersionUID = 1L;

    /** {@code docKind} of a device document (contract 7.1). */
    public static final String KIND_DEVICE = "device";
    /** {@code docKind} of a zone document (contract 7.2 to 7.4). */
    public static final String KIND_ZONE = "zone";

    /** Level code of the document: {@code DETAILED}, {@code CONTEXT} or {@code SUMMARY}. */
    private String level;
    private String docKind;
    private String docId;
    private String zoneId;
    private String episodeKey;
    private int episodeSeq;
    private String incidentId;
    private long changeSeq;
    private long windowStart;
    private long windowEnd;
    /** Set on a device document only. */
    private String deviceId;
    private Map<String, Object> source = new LinkedHashMap<>();

    public ProvenanceDocument() {
    }
}

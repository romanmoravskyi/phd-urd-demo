package org.romanmoravskyi.phd.usecases.water.episode;

import java.io.Serializable;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Names of the zone episode indices (contract 6.2) and the episode key {@code z017-0003} (contract 1). One
 * index per zone episode at each stage: {@code provenance-detailed-ep-z017-0003},
 * {@code provenance-aged-summary-ep-z017-0003}, {@code provenance-aged-aggregate-ep-z017-0003}.
 */
public final class EpisodeKeys {

    public static final String DETAILED_PREFIX = "provenance-detailed-ep-";
    public static final String AGED_SUMMARY_PREFIX = "provenance-aged-summary-ep-";
    public static final String AGED_AGGREGATE_PREFIX = "provenance-aged-aggregate-ep-";

    /** Stage codes of the catalog (contract 5.8) for the three index kinds. */
    public static final String STAGE_DETAILED = "detailed";
    public static final String STAGE_SUMMARY = "summary";
    public static final String STAGE_AGGREGATE = "aggregate";

    /** Contract 6.2. */
    public static final Pattern INDEX_NAME =
            Pattern.compile("^provenance-(detailed|aged-summary|aged-aggregate)-ep-z(\\d{3})-(\\d{4})$");
    private static final Pattern KEY = Pattern.compile("^z(\\d{3})-(\\d{4})$");

    private EpisodeKeys() {
    }

    /** {@code z017-0003}. */
    public static String key(String zoneId, int episodeSeq) {
        return String.format("z%s-%04d", zoneId, episodeSeq);
    }

    /** The index of the episode under a prefix: {@code prefix + episodeKey}. */
    public static String index(String prefix, String episodeKey) {
        return prefix + episodeKey;
    }

    /** {@code provenance-detailed-ep-<episodeKey>}. */
    public static String detailedIndex(String episodeKey) {
        return index(DETAILED_PREFIX, episodeKey);
    }

    /** Parses an episode key; {@code null} if it is not {@code z<3 digits>-<4 digits>}. */
    public static Parsed parseKey(String episodeKey) {
        if (episodeKey == null) {
            return null;
        }
        Matcher m = KEY.matcher(episodeKey);
        if (!m.matches()) {
            return null;
        }
        return new Parsed(null, m.group(1), Integer.parseInt(m.group(2)));
    }

    /** Parses an index name by contract 6.2; {@code null} for any other name. */
    public static Parsed parseIndex(String name) {
        if (name == null) {
            return null;
        }
        Matcher m = INDEX_NAME.matcher(name);
        if (!m.matches()) {
            return null;
        }
        String stage = switch (m.group(1)) {
            case "detailed" -> STAGE_DETAILED;
            case "aged-summary" -> STAGE_SUMMARY;
            default -> STAGE_AGGREGATE;
        };
        return new Parsed(stage, m.group(2), Integer.parseInt(m.group(3)));
    }

    /** A parsed index name or key. {@code stage} is {@code null} for a key. */
    public static final class Parsed implements Serializable {

        private static final long serialVersionUID = 1L;

        private final String stage;
        private final String zoneId;
        private final int episodeSeq;

        Parsed(String stage, String zoneId, int episodeSeq) {
            this.stage = stage;
            this.zoneId = zoneId;
            this.episodeSeq = episodeSeq;
        }

        public String getStage() {
            return stage;
        }

        public String getZoneId() {
            return zoneId;
        }

        public int getEpisodeSeq() {
            return episodeSeq;
        }

        public String getEpisodeKey() {
            return key(zoneId, episodeSeq);
        }
    }
}

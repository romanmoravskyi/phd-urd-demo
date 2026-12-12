package org.romanmoravskyi.phd.usecases.water.episode;

import java.io.Serializable;
import java.util.List;
import java.util.Map;

/**
 * The store calls of the zone episode sealer and the start of a new submission (contract 4). Derived from
 * {@code EpisodeStore} of the episode-seal job: every method except {@link #log} throws on failure, so a failed
 * seal step fails the task and the replay repeats it. There is no alias and no rollover: an episode's index is
 * named by its key.
 */
public interface ZoneEpisodeStore extends Serializable {

    /** Called once on the task before first use. */
    default void open() {
    }

    /** Refresh every zone episode index. */
    void refresh() throws Exception;

    /** Refresh the index and count its documents; an index that does not exist counts 0. */
    long countIndex(String index) throws Exception;

    /** Smallest {@code windowStart} and largest {@code windowEnd} of the index, or {@code null} if it holds none. */
    long[] windowBounds(String index) throws Exception;

    /** The mapping {@code _meta} of the index, or {@code null} if it has none or the index does not exist. */
    Map<String, Object> meta(String index) throws Exception;

    /** Replace the mapping {@code _meta} of the index. */
    void putMeta(String index, Map<String, Object> meta) throws Exception;

    /** Set {@code index.blocks.write=true}. */
    void blockWrites(String index) throws Exception;

    /** Force-merge to one segment and wait for it (or for the client timeout, which is logged). */
    void forceMerge(String index) throws Exception;

    /** Detailed zone episode indices without the write block. */
    List<String> unblockedEpisodeIndices() throws Exception;

    /** Detailed zone episode indices with the write block and without {@code _meta.sealedAt}. */
    List<String> blockedUnsealedEpisodeIndices() throws Exception;

    /**
     * Highest {@code episodeSeq} per zone over the index names of contract 6.2, the deletion records and the
     * episodes of the incident documents.
     */
    Map<String, Integer> maxEpisodeSeqByZone() throws Exception;

    /** Highest {@code incidentSeq} per zone in the incident index. */
    Map<String, Integer> maxIncidentSeqByZone() throws Exception;

    /** Write the incident document under its {@code incidentId}, visible on return. */
    void putIncident(IncidentRecord incident) throws Exception;

    /** Incident documents with status {@code OPEN}. */
    List<IncidentRecord> openIncidents() throws Exception;

    /** Best-effort write of one record into the seal log index (never throws). */
    void log(String id, Map<String, Object> document);
}

package org.romanmoravskyi.phd.usecases.storageprovenance.model;

import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;
import lombok.ToString;

import java.io.Serializable;
import java.util.Map;

/**
 * Pre-shaped, sink-ready OpenSearch document. Emitted by
 * {@code ProvenanceStorageRouterFunction} and translated 1:1 into an {@code IndexRequest} by the dumb
 * {@code TieredOpenSearchSinkProvider} emitter (the {@code Opensearch2Sink} emitter is a serializable
 * lambda with no {@code open()}, no metric group and no state, so all routing/dedup decisions must be made
 * upstream and land here fully materialized).
 *
 * <ul>
 *   <li>{@code targetAlias}: the write alias the document is indexed into (detailed / summary / subgraphs).</li>
 *   <li>{@code docId}: the OpenSearch {@code _id}. {@code null} for auto-id per-alert / summary docs;
 *       set to the content hash for content-addressed shared-subgraph docs, so a re-write after cache
 *       eviction is an idempotent overwrite of identical content.</li>
 *   <li>{@code source}: the JSON document body as a plain {@code Map}; field names match the deploy-side
 *       index templates under {@code deploy/opensearch/}.</li>
 * </ul>
 *
 * <p>Kryo-friendly: a mutable POJO with a no-arg constructor (the enclosing job registers this type with
 * Kryo). {@code source} is a plain {@code HashMap}, which Kryo serializes without a custom serializer.
 */
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@ToString
public class StorageDocument implements Serializable {

    /** Write alias to index into (e.g. {@code provenance-detailed-write}). */
    private String targetAlias;

    /** OpenSearch {@code _id}; {@code null} = auto-generated (per-alert / summary), set = content-addressed. */
    private String docId;

    /** Document body; keys match the deploy-side index-template mappings. */
    private Map<String, Object> source;
}

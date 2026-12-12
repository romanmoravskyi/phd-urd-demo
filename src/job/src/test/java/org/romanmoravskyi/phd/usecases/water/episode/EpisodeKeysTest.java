package org.romanmoravskyi.phd.usecases.water.episode;

import org.junit.jupiter.api.Test;
import org.romanmoravskyi.phd.usecases.water.level.ZoneLevelBook;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

/** Names of contract 6.2 and the episode key. */
class EpisodeKeysTest {

    @Test
    void keyMatchesTheZoneBook() {
        assertEquals("z017-0003", EpisodeKeys.key("017", 3));
        assertEquals(ZoneLevelBook.episodeKey("017", 3), EpisodeKeys.key("017", 3));
        assertEquals("provenance-detailed-ep-z017-0003", EpisodeKeys.detailedIndex("z017-0003"));
    }

    @Test
    void parsesTheThreeIndexNames() {
        assertParsed("provenance-detailed-ep-z017-0003", EpisodeKeys.STAGE_DETAILED);
        assertParsed("provenance-aged-summary-ep-z017-0003", EpisodeKeys.STAGE_SUMMARY);
        assertParsed("provenance-aged-aggregate-ep-z017-0003", EpisodeKeys.STAGE_AGGREGATE);
    }

    private static void assertParsed(String name, String stage) {
        EpisodeKeys.Parsed p = EpisodeKeys.parseIndex(name);
        assertEquals(stage, p.getStage());
        assertEquals("017", p.getZoneId());
        assertEquals(3, p.getEpisodeSeq());
        assertEquals("z017-0003", p.getEpisodeKey());
    }

    @Test
    void rejectsOtherNames() {
        assertNull(EpisodeKeys.parseIndex("provenance-detailed-000004"));
        assertNull(EpisodeKeys.parseIndex("provenance-detailed-ep-all-0003"));
        assertNull(EpisodeKeys.parseIndex("provenance-summary-000001"));
        assertNull(EpisodeKeys.parseIndex("provenance-detailed-ep-4"));
        assertNull(EpisodeKeys.parseIndex(null));
    }

    @Test
    void parsesAKey() {
        EpisodeKeys.Parsed p = EpisodeKeys.parseKey("z031-0012");
        assertNull(p.getStage());
        assertEquals("031", p.getZoneId());
        assertEquals(12, p.getEpisodeSeq());
        assertNull(EpisodeKeys.parseKey("all-0003"));
        assertNull(EpisodeKeys.parseKey("z17-0003"));
    }
}

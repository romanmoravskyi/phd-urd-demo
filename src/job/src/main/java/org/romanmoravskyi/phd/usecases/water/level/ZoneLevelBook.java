package org.romanmoravskyi.phd.usecases.water.level;

import org.romanmoravskyi.phd.provenance.ProvenanceLevel;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;

/**
 * The zone book: zones under watch, their incidents and episodes, the limit of detailed slots and the change
 * number, without Flink. Each input returns the journal records, the book events and the plan for the stamp.
 * One input raises {@code changeSeq} by at most 1, and only when the plan changed.
 *
 * <p>Level of a zone is {@code lower(ceiling, request)}: a zone under watch that holds a slot asks for DETAILED,
 * any other zone for CONTEXT. Slots belong to the first {@code maxDetailed} zones under watch, in the order the
 * zones were taken. A closed episode never continues: a zone that comes back under watch opens a new incident
 * and a new episode.
 */
public class ZoneLevelBook implements Serializable {

    private static final long serialVersionUID = 1L;

    private static final Logger LOG = LoggerFactory.getLogger(ZoneLevelBook.class);

    public static final String ACTION_WATCH = "WATCH";
    public static final String ACTION_RELEASE = "RELEASE";

    public static final String KIND_START = "START";
    public static final String KIND_CEILING = "CEILING";
    public static final String KIND_ZONE = "ZONE";

    public static final String REASON_START = "START";
    public static final String REASON_CEILING_DOWN = "CEILING_DOWN";
    public static final String REASON_CEILING_UP = "CEILING_UP";
    public static final String REASON_ANOMALY = "ANOMALY";
    public static final String REASON_CLEAN_WINDOWS = "CLEAN_WINDOWS";
    public static final String REASON_MANUAL_CLOSE = "MANUAL_CLOSE";
    public static final String REASON_DEFERRED_CEILING = "DEFERRED_CEILING";
    public static final String REASON_DEFERRED_LIMIT = "DEFERRED_LIMIT";
    public static final String REASON_SLOT_FREED = "SLOT_FREED";

    public static final String EVENT_EPISODE_OPENED = "EPISODE_OPENED";
    public static final String EVENT_EPISODE_ENDED = "EPISODE_ENDED";
    public static final String EVENT_INCIDENT_OPENED = "INCIDENT_OPENED";
    public static final String EVENT_INCIDENT_CLOSED = "INCIDENT_CLOSED";
    public static final String EVENT_INCIDENT_DEFERRED = "INCIDENT_DEFERRED";

    public static final String CLOSED_BY_CEILING = "CEILING";
    public static final String DEFERRED_CEILING = "CEILING";
    public static final String DEFERRED_LIMIT = "LIMIT";

    private final int maxDetailed;
    private final String runId;
    private final ZoneLevelPolicy policy = new ZoneLevelPolicy();
    private ZoneLevelBookState state;

    public ZoneLevelBook(ZoneLevelSettings settings, String runId,
                         Map<String, Integer> lastEpisodeSeqByZone, Map<String, Integer> lastIncidentSeqByZone) {
        if (settings == null) {
            throw new IllegalArgumentException("Settings must not be null");
        }
        this.maxDetailed = settings.getMaxDetailed();
        this.runId = runId;
        this.state = new ZoneLevelBookState();
        this.state.setCeiling(WaterLevel.DETAILED.name());
        if (lastEpisodeSeqByZone != null) {
            this.state.getLastEpisodeSeqByZone().putAll(lastEpisodeSeqByZone);
        }
        if (lastIncidentSeqByZone != null) {
            this.state.getLastIncidentSeqByZone().putAll(lastIncidentSeqByZone);
        }
    }

    /** The plan in force before the first input: ceiling DETAILED, every zone CONTEXT, {@code changeSeq} 0. */
    public static ZoneLevelPlan initialPlan() {
        ZoneLevelPlan plan = new ZoneLevelPlan();
        plan.setChangeSeq(0L);
        plan.setCeiling(WaterLevel.DETAILED.name());
        plan.setDefaultLevel(WaterLevels.SET.lower(WaterLevel.DETAILED, WaterLevel.CONTEXT).name());
        return plan;
    }

    /** A message of the control source; the same ceiling is a heartbeat. A {@code null} level is skipped. */
    public Result onCeiling(ProvenanceLevel level, long at) {
        Result result = new Result();
        if (level == null) {
            LOG.warn("Zone book skipped a control message without a level");
            result.plan = plan();
            return result;
        }
        start(result, at);
        WaterLevel before = ceiling();
        WaterLevel after = WaterLevel.fromCeiling(level);
        if (after != before) {
            long seq = state.getChangeSeq() + 1;
            state.setChangeSeq(seq);
            state.setCeiling(after.name());
            boolean down = WaterLevels.SET.rank(after) < WaterLevels.SET.rank(before);
            String reason = down ? REASON_CEILING_DOWN : REASON_CEILING_UP;
            result.changes.add(change(KIND_CEILING, null, streamLevel(before), streamLevel(after), reason, seq, at));
            recompute(result, before, after, reason, seq, at);
        }
        result.plan = plan();
        return result;
    }

    /** A message of the watch topic, processed at the event's own time. */
    public Result onWatch(ZoneWatchEvent event) {
        return onWatch(event, event == null ? 0L : event.getAt());
    }

    /** A message of the watch topic, processed at {@code at} (processing time of the combiner). */
    public Result onWatch(ZoneWatchEvent event, long at) {
        Result result = new Result();
        if (!valid(event)) {
            result.plan = plan();
            return result;
        }
        start(result, at);
        if (ACTION_WATCH.equals(event.getAction())) {
            watch(result, event, at);
        } else {
            release(result, event, at);
        }
        result.plan = plan();
        return result;
    }

    /** The plan of the current state; zones lists only the zones under watch. */
    public ZoneLevelPlan plan() {
        WaterLevel c = ceiling();
        ZoneLevelPlan plan = new ZoneLevelPlan();
        plan.setChangeSeq(state.getChangeSeq());
        plan.setCeiling(c.name());
        plan.setDefaultLevel(streamLevel(c).name());
        for (ZoneLevelBookState.WatchedZone w : state.getWatched()) {
            ZoneLevel z = new ZoneLevel();
            z.setLevel(w.getLevel());
            z.setIncidentId(w.getIncidentId());
            if (WaterLevel.DETAILED.name().equals(w.getLevel()) && w.getEpisodeSeq() > 0) {
                z.setEpisodeSeq(w.getEpisodeSeq());
                z.setEpisodeKey(episodeKey(w.getZoneId(), w.getEpisodeSeq()));
            }
            plan.getZones().put(w.getZoneId(), z);
        }
        return plan;
    }

    public ZoneLevelBookState snapshot() {
        return state.copy();
    }

    public void restore(ZoneLevelBookState restored) {
        if (restored == null) {
            throw new IllegalArgumentException("State must not be null");
        }
        ZoneLevelBookState copy = restored.copy();
        if (copy.getCeiling() == null) {
            copy.setCeiling(WaterLevel.DETAILED.name());
        }
        this.state = copy;
    }

    /** {@code z017-0004}: zone and episode number. */
    public static String episodeKey(String zoneId, int episodeSeq) {
        return String.format("z%s-%04d", zoneId, episodeSeq);
    }

    /** {@code inc-z017-0001}: zone and incident number. */
    public static String incidentId(String zoneId, int incidentSeq) {
        return String.format("inc-z%s-%04d", zoneId, incidentSeq);
    }

    private boolean valid(ZoneWatchEvent event) {
        if (event == null) {
            LOG.warn("Zone book skipped an empty watch message");
            return false;
        }
        if (event.getZoneId() == null || event.getZoneId().trim().isEmpty()) {
            LOG.warn("Zone book skipped a watch message without a zone: action={}", event.getAction());
            return false;
        }
        if (!ACTION_WATCH.equals(event.getAction()) && !ACTION_RELEASE.equals(event.getAction())) {
            LOG.warn("Zone book skipped a watch message with an unknown action: zone={} action={}",
                    event.getZoneId(), event.getAction());
            return false;
        }
        if (event.getReason() == null || event.getReason().trim().isEmpty()) {
            LOG.warn("Zone book skipped a watch message without a reason: zone={} action={}",
                    event.getZoneId(), event.getAction());
            return false;
        }
        if (ACTION_RELEASE.equals(event.getAction())
                && !REASON_CLEAN_WINDOWS.equals(event.getReason())
                && !REASON_MANUAL_CLOSE.equals(event.getReason())) {
            LOG.warn("Zone book skipped a release with an unknown reason: zone={} reason={}",
                    event.getZoneId(), event.getReason());
            return false;
        }
        return true;
    }

    private void start(Result result, long at) {
        if (state.isStarted()) {
            return;
        }
        state.setStarted(true);
        WaterLevel stream = streamLevel(ceiling());
        result.changes.add(change(KIND_START, null, stream, stream, REASON_START, state.getChangeSeq(), at));
    }

    private void watch(Result result, ZoneWatchEvent event, long at) {
        String zoneId = event.getZoneId();
        if (find(zoneId) >= 0) {
            return;
        }
        long seq = state.getChangeSeq() + 1;
        state.setChangeSeq(seq);
        WaterLevel c = ceiling();

        int incidentSeq = state.getLastIncidentSeqByZone().getOrDefault(zoneId, 0) + 1;
        state.getLastIncidentSeqByZone().put(zoneId, incidentSeq);
        ZoneLevelBookState.WatchedZone w = new ZoneLevelBookState.WatchedZone();
        w.setZoneId(zoneId);
        w.setDistrictId(event.getDistrictId());
        w.setCause(event.getReason());
        w.setIncidentSeq(incidentSeq);
        w.setIncidentId(incidentId(zoneId, incidentSeq));
        w.setLevel(policy.initial().name());
        state.getWatched().add(w);

        ZoneBookEvent opened = event(EVENT_INCIDENT_OPENED, w, seq, at);
        opened.setCause(w.getCause());
        result.events.add(opened);

        boolean slot = state.getWatched().size() <= maxDetailed;
        WaterLevel stream = streamLevel(c);
        if (slot && c == WaterLevel.DETAILED) {
            raise(result, w, WaterLevel.CONTEXT, REASON_ANOMALY, false, seq, at);
        } else if (slot) {
            w.setLevel(level(w, c, true).name());
            deferByCeiling(result, w, seq, at);
        } else {
            w.setLevel(stream.name());
            w.setDeferred(DEFERRED_LIMIT);
            result.changes.add(zoneChange(w, stream, stream, REASON_DEFERRED_LIMIT, seq, at));
            ZoneBookEvent deferred = event(EVENT_INCIDENT_DEFERRED, w, seq, at);
            deferred.setDeferred(DEFERRED_LIMIT);
            result.events.add(deferred);
        }
    }

    private void release(Result result, ZoneWatchEvent event, long at) {
        String zoneId = event.getZoneId();
        int index = find(zoneId);
        if (index < 0) {
            return;
        }
        ZoneLevelBookState.WatchedZone w = state.getWatched().get(index);
        String reason = event.getReason();
        if (REASON_MANUAL_CLOSE.equals(reason) && !w.getIncidentId().equals(event.getIncidentId())) {
            LOG.warn("Zone book ignored a manual close of zone {}: incident {} is not the open incident {}",
                    zoneId, event.getIncidentId(), w.getIncidentId());
            return;
        }
        long seq = state.getChangeSeq() + 1;
        state.setChangeSeq(seq);
        WaterLevel c = ceiling();
        WaterLevel stream = streamLevel(c);
        String closeReason = REASON_MANUAL_CLOSE.equals(reason) ? event.getCloseReason() : null;

        WaterLevel from = WaterLevel.valueOf(w.getLevel());
        int endedEpisode = w.getEpisodeSeq();
        if (endedEpisode > 0) {
            ZoneBookEvent ended = episodeEvent(EVENT_EPISODE_ENDED, w, endedEpisode, seq, at);
            ended.setClosedBy(reason);
            ended.setCloseReason(closeReason);
            result.events.add(ended);
        } else {
            from = stream;
        }
        ZoneBookEvent closed = event(EVENT_INCIDENT_CLOSED, w, seq, at);
        closed.setCause(w.getCause());
        closed.setClosedBy(reason);
        closed.setCloseReason(closeReason);
        result.events.add(closed);

        state.getWatched().remove(index);
        w.setEpisodeSeq(0);
        w.setLevel(stream.name());
        ZoneLevelChange released = zoneChange(w, from, stream, reason, seq, at);
        if (endedEpisode > 0) {
            released.setEpisodeSeq(endedEpisode);
            released.setEpisodeKey(episodeKey(zoneId, endedEpisode));
        }
        released.setCloseReason(closeReason);
        result.changes.add(released);

        boolean heldSlot = index < maxDetailed;
        if (heldSlot && state.getWatched().size() >= maxDetailed) {
            ZoneLevelBookState.WatchedZone waiting = state.getWatched().get(maxDetailed - 1);
            WaterLevel level = WaterLevel.valueOf(waiting.getLevel());
            result.changes.add(zoneChange(waiting, level, level, REASON_SLOT_FREED, seq, at));
            if (c == WaterLevel.DETAILED) {
                raise(result, waiting, level, REASON_ANOMALY, true, seq, at);
            } else {
                waiting.setLevel(level(waiting, c, true).name());
                deferByCeiling(result, waiting, seq, at);
            }
        }
    }

    /** Ceiling changed: every zone under watch moves to its new level; zones not under watch get no record. */
    private void recompute(Result result, WaterLevel before, WaterLevel after, String reason, long seq, long at) {
        List<ZoneLevelBookState.WatchedZone> watched = state.getWatched();
        for (int i = 0; i < watched.size(); i++) {
            ZoneLevelBookState.WatchedZone w = watched.get(i);
            boolean slot = i < maxDetailed;
            WaterLevel old = WaterLevel.valueOf(w.getLevel());
            WaterLevel next = level(w, after, slot);
            if (w.getEpisodeSeq() > 0 && after != WaterLevel.DETAILED) {
                int ended = w.getEpisodeSeq();
                ZoneBookEvent endedEvent = episodeEvent(EVENT_EPISODE_ENDED, w, ended, seq, at);
                endedEvent.setClosedBy(CLOSED_BY_CEILING);
                endedEvent.setClosedByLevel(after.name());
                result.events.add(endedEvent);
                w.setEpisodeSeq(0);
                w.setLevel(next.name());
                ZoneLevelChange down = zoneChange(w, old, next, REASON_CEILING_DOWN, seq, at);
                down.setEpisodeSeq(ended);
                down.setEpisodeKey(episodeKey(w.getZoneId(), ended));
                result.changes.add(down);
                deferByCeiling(result, w, seq, at);
            } else if (slot && after == WaterLevel.DETAILED && w.getEpisodeSeq() == 0) {
                raise(result, w, old, REASON_CEILING_UP, true, seq, at);
            } else {
                w.setLevel(next.name());
                if (next != old) {
                    result.changes.add(zoneChange(w, old, next, reason, seq, at));
                }
                if (slot && after != WaterLevel.DETAILED && !DEFERRED_CEILING.equals(w.getDeferred())) {
                    deferByCeiling(result, w, seq, at);
                }
            }
        }
    }

    /** Zone goes to DETAILED with a new episode; ends a deferral first when there was one. */
    private void raise(Result result, ZoneLevelBookState.WatchedZone w, WaterLevel from, String reason,
                       boolean endsDeferral, long seq, long at) {
        int episodeSeq = state.getLastEpisodeSeqByZone().getOrDefault(w.getZoneId(), 0) + 1;
        state.getLastEpisodeSeqByZone().put(w.getZoneId(), episodeSeq);
        w.setEpisodeSeq(episodeSeq);
        w.setLevel(WaterLevel.DETAILED.name());
        w.setDeferred(null);
        ZoneLevelChange up = zoneChange(w, from, WaterLevel.DETAILED, reason, seq, at);
        up.setEpisodeSeq(episodeSeq);
        up.setEpisodeKey(episodeKey(w.getZoneId(), episodeSeq));
        result.changes.add(up);
        if (endsDeferral) {
            ZoneBookEvent deferred = event(EVENT_INCIDENT_DEFERRED, w, seq, at);
            deferred.setDeferred(null);
            result.events.add(deferred);
        }
        result.events.add(episodeEvent(EVENT_EPISODE_OPENED, w, episodeSeq, seq, at));
    }

    private void deferByCeiling(Result result, ZoneLevelBookState.WatchedZone w, long seq, long at) {
        WaterLevel level = WaterLevel.valueOf(w.getLevel());
        w.setDeferred(DEFERRED_CEILING);
        result.changes.add(zoneChange(w, level, level, REASON_DEFERRED_CEILING, seq, at));
        ZoneBookEvent deferred = event(EVENT_INCIDENT_DEFERRED, w, seq, at);
        deferred.setDeferred(DEFERRED_CEILING);
        result.events.add(deferred);
    }

    private WaterLevel level(ZoneLevelBookState.WatchedZone w, WaterLevel c, boolean slot) {
        return policy.next(WaterLevel.valueOf(w.getLevel()), new ZoneLevelPolicy.Input(c, slot));
    }

    private WaterLevel ceiling() {
        return WaterLevel.valueOf(state.getCeiling());
    }

    private WaterLevel streamLevel(WaterLevel c) {
        return policy.next(policy.initial(), new ZoneLevelPolicy.Input(c, false));
    }

    private int find(String zoneId) {
        List<ZoneLevelBookState.WatchedZone> watched = state.getWatched();
        for (int i = 0; i < watched.size(); i++) {
            if (watched.get(i).getZoneId().equals(zoneId)) {
                return i;
            }
        }
        return -1;
    }

    private ZoneLevelChange change(String kind, String zoneId, WaterLevel from, WaterLevel to, String reason,
                                   long seq, long at) {
        ZoneLevelChange c = new ZoneLevelChange();
        c.setRunId(runId);
        c.setChangeSeq(seq);
        c.setAt(at);
        c.setKind(kind);
        c.setZoneId(zoneId);
        c.setFrom(from.name());
        c.setTo(to.name());
        c.setReason(reason);
        c.setCeiling(state.getCeiling());
        return c;
    }

    private ZoneLevelChange zoneChange(ZoneLevelBookState.WatchedZone w, WaterLevel from, WaterLevel to,
                                       String reason, long seq, long at) {
        ZoneLevelChange c = change(KIND_ZONE, w.getZoneId(), from, to, reason, seq, at);
        c.setIncidentId(w.getIncidentId());
        if (w.getEpisodeSeq() > 0) {
            c.setEpisodeSeq(w.getEpisodeSeq());
            c.setEpisodeKey(episodeKey(w.getZoneId(), w.getEpisodeSeq()));
        }
        return c;
    }

    private ZoneBookEvent event(String kind, ZoneLevelBookState.WatchedZone w, long seq, long at) {
        ZoneBookEvent e = new ZoneBookEvent();
        e.setKind(kind);
        e.setZoneId(w.getZoneId());
        e.setDistrictId(w.getDistrictId());
        e.setIncidentId(w.getIncidentId());
        e.setIncidentSeq(w.getIncidentSeq());
        e.setChangeSeq(seq);
        e.setAt(at);
        return e;
    }

    private ZoneBookEvent episodeEvent(String kind, ZoneLevelBookState.WatchedZone w, int episodeSeq,
                                       long seq, long at) {
        ZoneBookEvent e = event(kind, w, seq, at);
        e.setEpisodeSeq(episodeSeq);
        e.setEpisodeKey(episodeKey(w.getZoneId(), episodeSeq));
        return e;
    }

    /** Output of one input: journal records and book events in the order of the changes, then the plan. */
    public static final class Result implements Serializable {

        private static final long serialVersionUID = 1L;

        private final List<ZoneLevelChange> changes = new ArrayList<>();
        private final List<ZoneBookEvent> events = new ArrayList<>();
        private ZoneLevelPlan plan;

        public List<ZoneLevelChange> getChanges() {
            return Collections.unmodifiableList(changes);
        }

        public List<ZoneBookEvent> getEvents() {
            return Collections.unmodifiableList(events);
        }

        public ZoneLevelPlan getPlan() {
            return plan;
        }
    }
}

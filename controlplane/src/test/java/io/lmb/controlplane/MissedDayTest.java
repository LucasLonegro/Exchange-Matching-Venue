package io.lmb.controlplane;

import io.lmb.controlplane.db.Database;
import io.lmb.controlplane.db.Store;
import io.lmb.sbe.SymbolState;
import io.lmb.testkit.InMemoryVenue;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.nio.file.Path;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.List;

import static io.lmb.controlplane.TestSupport.MS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Missed and lost trading days on the default (Paris) calendar: 07:00 pre-open, 07:15 opening auction, 09:00
 * continuous, 17:30 closing auction, 17:35 close, 19:00 day roll. November 2026: Monday 16 .. Friday 20, Monday 23.
 */
class MissedDayTest
{
    private static final ZoneId PARIS = ZoneId.of("Europe/Paris");
    private static final int[] SHARD0 = {1, 2, 3};
    private static final int[] SHARD1 = {5, 6, 7};

    private final ScriptedShard s0 = new ScriptedShard(0, null);
    private final ScriptedShard s1 = new ScriptedShard(1, null);
    private final String url = TestSupport.h2Url("missed");
    private final Path data = TestSupport.dataDir();
    private final List<ControlPlane> started = new ArrayList<>();
    private InMemoryVenue venue;

    private static long at(final int day, final int h, final int m)
    {
        return ZonedDateTime.of(2026, 11, day, h, m, 0, 0, PARIS).toInstant().toEpochMilli() * MS;
    }

    private ControlPlaneConfig config(final String instance)
    {
        final ControlPlaneConfig cfg = TestSupport.config(url, data, instance);
        cfg.schedulerEnabled = true;
        cfg.enforce = true;
        cfg.schedulerLeadMs = 60_000;
        cfg.schedulerGraceMs = 2_000;
        cfg.allocatorRefreshMs = 3_600_000;
        return cfg;
    }

    private ControlPlane start(final ControlPlaneConfig cfg) throws Exception
    {
        final ControlPlane cp = new ControlPlane(cfg, venue, TestSupport.venueClock(venue));
        cp.start(false);
        started.add(cp);
        return cp;
    }

    @AfterEach
    void stop()
    {
        for (final ControlPlane cp : started)
        {
            try
            {
                cp.close();
            }
            catch (final RuntimeException ignored)
            {
                // already killed
            }
        }
    }

    private void runTo(final long epochNs, final long stepMs, final ControlPlane... cps)
    {
        while (venue.nowNs() < epochNs)
        {
            venue.advanceTimeTo(Math.min(epochNs, venue.nowNs() + stepMs * MS));
            for (final ControlPlane cp : cps)
            {
                cp.step();
            }
        }
    }

    private static List<String> schedule(final ScriptedShard s, final int from)
    {
        final List<String> all = s.received().stream()
            .filter(x -> x.startsWith("STATE") || x.startsWith("FIRE") || x.startsWith("ROLL")).toList();
        return all.subList(from, all.size());
    }

    private static int scheduleSize(final ScriptedShard s)
    {
        return schedule(s, 0).size();
    }

    private static void assertStates(final ScriptedShard s, final int[] ids, final SymbolState want)
    {
        for (final int id : ids)
        {
            assertEquals(want, s.state(id), "symbol " + id);
        }
    }

    /** Every symbol state change on the shard after `from` that left PRE_OPEN/CLOSED happened at its current date. */
    private static void assertNothingOpenedBeforeRoll(final List<String> sched, final String roll)
    {
        final int r = sched.indexOf(roll);
        assertTrue(r >= 0, roll + " in " + sched);
        for (final String x : sched.subList(0, r))
        {
            assertFalse(x.contains("AUCTION_CALL") || x.contains("CONTINUOUS"), "stale day opened: " + x + " in " + sched);
        }
    }

    @Test
    void controlPlaneDownFromBeforeTheCloseToAfterTheNextOpen() throws Exception
    {
        venue = new InMemoryVenue(at(16, 6, 0), s0, s1);
        final ControlPlane a = start(config("a"));
        runTo(at(16, 12, 0), 10_000, a);
        assertStates(s0, SHARD0, SymbolState.CONTINUOUS);
        assertEquals(20261116, s0.tradingDate());
        a.kill();

        // nobody closes Monday or rolls it; Tuesday opens without a control plane
        venue.advanceTimeTo(at(17, 10, 0));
        assertStates(s0, SHARD0, SymbolState.CONTINUOUS);
        final int mark0 = scheduleSize(s0);
        final int mark1 = scheduleSize(s1);

        final ControlPlane b = start(config("a"));
        runTo(at(17, 10, 1), 1_000, b);
        for (final ScriptedShard s : new ScriptedShard[] {s0, s1})
        {
            final List<String> sched = schedule(s, s == s0 ? mark0 : mark1);
            assertEquals("ROLL 20261117", sched.get(0), "rolled straight away, in trading hours: " + sched);
            assertEquals(20261117, s.tradingDate());
        }
        assertStates(s0, SHARD0, SymbolState.CONTINUOUS);
        assertStates(s1, SHARD1, SymbolState.CONTINUOUS);
        assertEquals(1.0, b.metrics().lateRolls(0));
        assertEquals(0.0, b.metrics().skippedDays(0));

        // and the day then runs on the calendar
        runTo(at(17, 19, 1), 10_000, b);
        assertEquals(20261118, s0.tradingDate());
        assertEquals(1, s0.count("FIRE * CLOSED"), "Tuesday closed by its timer (Monday was closed by the roll)");
        assertEquals(1.0, b.metrics().lateRolls(0), "the scheduled roll is not late");
    }

    @Test
    void wholeVenueDownForSeveralTradingDaysAcrossAWeekendAndAHoliday() throws Exception
    {
        venue = new InMemoryVenue(at(19, 6, 0), s0, s1);
        TestSupport.seed(url, TestSupport.SYMBOLS, TestSupport.FIRMS);
        try (Database db = Database.open(url, "sa", "", 1))
        {
            db.tx(c ->
            {
                Store.upsertCalendar(c, new Store.CalendarRow(20261123, false, null, null, null, null, null, null, "holiday"), 1);
                return null;
            });
        }
        final ControlPlane a = start(config("a"));
        runTo(at(19, 12, 0), 10_000, a);
        assertEquals(20261119, s0.tradingDate());
        assertStates(s1, SHARD1, SymbolState.CONTINUOUS);

        // Thursday noon: everything stops (control plane, both shards) until Tuesday 08:00
        a.kill();
        for (int s = 0; s < 2; s++)
        {
            venue.setAvailable(s, false);
        }
        s0.stop();
        s1.stop();
        venue.advanceTimeTo(at(24, 8, 0));
        final int mark0 = scheduleSize(s0);
        final int mark1 = scheduleSize(s1);
        s0.restart(venue.nowNs());
        s1.restart(venue.nowNs());
        venue.setAvailable(0, true);
        venue.setAvailable(1, true);

        final ControlPlane b = start(config("b"));
        runTo(at(24, 9, 1), 1_000, b);
        for (final ScriptedShard s : new ScriptedShard[] {s0, s1})
        {
            final List<String> sched = schedule(s, s == s0 ? mark0 : mark1);
            assertEquals("ROLL 20261124", sched.get(0), "one roll straight to Tuesday: " + sched);
            assertEquals(1, sched.stream().filter(x -> x.startsWith("ROLL")).count(), sched.toString());
            assertTrue(sched.contains("STATE * CONTINUOUS eff=" + at(24, 9, 0)), "Tuesday's timers follow the roll: " + sched);
            assertEquals(20261124, s.tradingDate());
        }
        assertStates(s0, SHARD0, SymbolState.CONTINUOUS);
        assertStates(s1, SHARD1, SymbolState.CONTINUOUS);
        assertEquals(1.0, b.metrics().lateRolls(0));
        assertEquals(1.0, b.metrics().skippedDays(0), "Friday 20 missed (the weekend and Monday's holiday do not trade)");
    }

    @Test
    void shardDownDuringTheRollIsRolledThenOpenedWhenItComesBackMidSession() throws Exception
    {
        venue = new InMemoryVenue(at(16, 6, 0), s0, s1);
        final ControlPlane a = start(config("a"));
        runTo(at(16, 18, 0), 10_000, a);
        venue.setAvailable(1, false);
        s1.stop();
        runTo(at(17, 11, 0), 10_000, a);
        assertEquals(20261117, s0.tradingDate());
        assertStates(s0, SHARD0, SymbolState.CONTINUOUS);
        assertEquals(20261116, s1.tradingDate());
        assertStates(s1, SHARD1, SymbolState.CLOSED);

        final int mark = scheduleSize(s1);
        s1.restart(venue.nowNs());
        venue.setAvailable(1, true);
        runTo(at(17, 11, 1), 1_000, a);
        final List<String> sched = schedule(s1, mark);
        assertEquals("ROLL 20261117", sched.get(0), sched.toString());
        assertStates(s1, SHARD1, SymbolState.CONTINUOUS);
        assertEquals(20261117, s1.tradingDate());
        assertEquals(1.0, a.metrics().lateRolls(1));
        assertEquals(0.0, a.metrics().lateRolls(0));
    }

    @Test
    void timerHeldByADownShardFiresBeforeItsRollButNeverApplies() throws Exception
    {
        venue = new InMemoryVenue(at(16, 8, 50), s0, s1);
        final ControlPlane a = start(config("a"));
        runTo(at(16, 8, 59) + 30_000 * MS, 1_000, a);
        assertStates(s0, SHARD0, SymbolState.AUCTION_CALL);
        assertEquals(1, s0.count("STATE * CONTINUOUS eff=" + at(16, 9, 0)), "Monday's open pre-sent");
        assertEquals(at(16, 9, 0) + 2_000 * MS, s0.latestTimeNs(at(16, 9, 0)), "latestTimeNs = effective time + graceMs");
        // shard 0 stops in the opening auction with the 09:00 CONTINUOUS timer inside it and is back Tuesday 10:00
        venue.setAvailable(0, false);
        s0.stop();
        runTo(at(17, 10, 0), 10_000, a);
        assertEquals(20261117, s1.tradingDate());
        final int mark = s0.received().size();
        s0.restart(venue.nowNs());
        venue.setAvailable(0, true);
        runTo(at(17, 10, 1), 1_000, a);
        final List<String> sched = s0.received().subList(mark, s0.received().size()).stream()
            .filter(x -> x.startsWith("STATE") || x.startsWith("FIRE") || x.startsWith("ROLL") || x.startsWith("EXPIRED")
                || x.startsWith("CANCEL") || x.startsWith("CHANGED")).toList();
        // the held timer fires at restart, before the roll, and is rejected: Monday's book is never opened on Tuesday
        assertEquals("EXPIRED * CONTINUOUS @" + at(17, 10, 0), sched.get(0), "the held timer fires at restart: " + sched);
        final int roll = sched.indexOf("ROLL 20261117");
        assertTrue(roll > 0, sched.toString());
        assertFalse(sched.stream().anyMatch(x -> x.startsWith("FIRE")), "no Monday timer applies: " + sched);
        assertFalse(sched.stream().anyMatch(x -> x.startsWith("CHANGED") && x.endsWith("date=20261116")),
            "no state change on Monday's book: " + sched);
        // after the roll, enforcement opens Tuesday
        assertStates(s0, SHARD0, SymbolState.CONTINUOUS);
    }

    @Test
    void timerFiringPastItsGraceAfterAShortOutageIsRejectedAndEnforcementOpens() throws Exception
    {
        venue = new InMemoryVenue(at(16, 8, 50), s0, s1);
        final ControlPlaneConfig cfg = config("a");
        cfg.commandTimeoutMs = 30_000; // the timer command is still tracked when its rejection arrives
        final ControlPlane a = start(cfg);
        runTo(at(16, 8, 59) + 30_000 * MS, 1_000, a);
        assertStates(s0, SHARD0, SymbolState.AUCTION_CALL);
        venue.setAvailable(0, false);
        s0.stop();
        runTo(at(16, 9, 0) + 5_000 * MS, 1_000, a); // down 5 s across 09:00, graceMs is 2 s
        final int mark = s0.received().size();
        s0.restart(venue.nowNs());
        venue.setAvailable(0, true);
        runTo(at(16, 9, 0) + 10_000 * MS, 1_000, a);
        final List<String> after = s0.received().subList(mark, s0.received().size());
        assertEquals("EXPIRED * CONTINUOUS @" + (at(16, 9, 0) + 5_000 * MS), after.get(0), after.toString());
        assertFalse(after.stream().anyMatch(x -> x.startsWith("FIRE")), after.toString());
        assertEquals("EXPIRED/EXPIRED_TRANSITION", a.db().read(c -> Database.queryOne(c,
            "SELECT status || '/' || reject_reason FROM command_log WHERE cmd_key = ?", rs -> rs.getString(1),
            "sched:20261116:CONTINUOUS:0")));
        assertStates(s0, SHARD0, SymbolState.CONTINUOUS); // by enforcement
        assertStates(s1, SHARD1, SymbolState.CONTINUOUS); // by its timer
        assertEquals(1, s1.count("FIRE * CONTINUOUS @" + at(16, 9, 0)));
    }

    @Test
    void staleShardIsNeitherOpenedByEnforcementNorGivenTheNewDaysTimers() throws Exception
    {
        venue = new InMemoryVenue(at(16, 18, 0), s0, s1);
        final ControlPlane a = start(config("a"));
        runTo(at(16, 18, 59), 1_000, a);
        // shard 1 is reachable but loses every command from Monday's roll on: it stays on Monday through Tuesday's open
        venue.dropNextOffers(1, Integer.MAX_VALUE);
        runTo(at(17, 9, 30), 10_000, a);
        assertEquals(20261117, s0.tradingDate());
        assertStates(s0, SHARD0, SymbolState.CONTINUOUS);
        assertEquals(20261116, s1.tradingDate());
        assertEquals(0L, (long)a.db().read(c -> Database.queryLong(c,
            "SELECT COUNT(*) FROM command_log WHERE shard_id = 1 AND kind = 'SYMBOL_STATE' AND created_ms > ?", at(16, 18, 59) / MS)),
            "no timer and no enforcement for the stale shard");
        assertTrue((long)a.db().read(c -> Database.queryLong(c,
            "SELECT COUNT(*) FROM command_log WHERE shard_id = 1 AND kind = 'DAY_ROLLOVER'")) >= 2, "the roll is retried");

        final int mark = scheduleSize(s1);
        venue.dropNextOffers(1, 0);
        runTo(at(17, 9, 31), 1_000, a);
        final List<String> sched = schedule(s1, mark);
        assertEquals("ROLL 20261117", sched.get(0), sched.toString());
        assertNothingOpenedBeforeRoll(schedule(s1, 0), "ROLL 20261117");
        assertStates(s1, SHARD1, SymbolState.CONTINUOUS);
        assertEquals(1.0, a.metrics().lateRolls(1));
    }

    @Test
    void controlPlaneFailoverInTheMiddleOfARoll() throws Exception
    {
        venue = new InMemoryVenue(at(16, 18, 0), s0, s1);
        final ControlPlane a = start(config("a"));
        runTo(at(16, 18, 1), 1_000, a);
        assertEquals(20261116, s0.tradingDate());
        final ControlPlane b = start(config("b"));
        runTo(at(16, 18, 59) + 59_000 * MS, 1_000, a, b);
        // a sends both rolls at 19:00; shard 0 loses its copy, shard 1 applies it but a dies before seeing DayRolled
        venue.dropNextOffers(0, 1);
        venue.advanceTimeTo(at(16, 19, 0));
        a.step();
        assertEquals(1, s1.count("ROLL 20261117"));
        assertEquals(20261116, s0.tradingDate());
        a.kill();
        runTo(at(16, 19, 0) + 5_000 * MS, 50, b);
        assertTrue(b.lease().isLeader());
        assertEquals(20261117, s0.tradingDate(), "the new leader completes the roll");
        assertEquals(1, s0.count("ROLL 20261117"));
        assertEquals(1, s1.count("ROLL 20261117"), "applied once; the resend is rejected as not advancing");
        assertEquals(0L, (long)b.db().read(c -> Database.queryLong(c,
            "SELECT COUNT(*) FROM command_log WHERE kind = 'DAY_ROLLOVER' AND status IN ('FAILED', 'REJECTED')")));
        runTo(at(17, 9, 1), 10_000, b);
        assertStates(s0, SHARD0, SymbolState.CONTINUOUS);
        assertStates(s1, SHARD1, SymbolState.CONTINUOUS);
        assertEquals(0.0, b.metrics().lateRolls(0));
    }

    @Test
    void manualRollIsRefusedWhileACalendarTimerIsPending() throws Exception
    {
        venue = new InMemoryVenue(at(16, 17, 0), s0, s1);
        final ControlPlane a = start(config("a"));
        runTo(at(16, 17, 29) + 30_000 * MS, 1_000, a);
        a.db().tx(c -> Store.insertAudit(c, "test", "a", "DAY_ROLL", "{\"tradingDate\":20261117,\"shardId\":0}", venue.nowNs() / MS));
        runTo(at(16, 17, 29) + 32_000 * MS, 100, a);
        final Store.AuditRow audit = a.db().read(c -> Store.audits(c, Long.MAX_VALUE, 1)).get(0);
        assertEquals("REJECTED", audit.status());
        assertTrue(audit.outcome().contains("scheduled transition pending"), audit.outcome());
        assertEquals(0, s0.count("ROLL 20261117"));
    }

    @Test
    void compressedCalendarIsRefusedOutsideTests()
    {
        venue = new InMemoryVenue(at(16, 6, 0), s0, s1);
        final ControlPlaneConfig cfg = config("a");
        cfg.calendarCycleSec = 60;
        cfg.allowDefaultTokens = false;
        assertThrows(IllegalStateException.class, () -> new ControlPlane(cfg, venue, TestSupport.venueClock(venue)).start(false));
        final ControlPlaneConfig shortCycle = config("a");
        shortCycle.calendarCycleSec = 5;
        assertThrows(IllegalStateException.class, () -> new ControlPlane(shortCycle, venue, TestSupport.venueClock(venue)).start(false));
    }

    @Test
    void compressedCalendarRollsTheShardsEveryCycleAcrossWeekendsHolidaysAndRestarts() throws Exception
    {
        // Friday 20 10:00; Monday 23 a holiday: cycle 0 = Fri 20, 1 = Tue 24, 2 = Wed 25, 3 = Thu 26, 4 = Fri 27, 5 = Mon 30
        venue = new InMemoryVenue(at(20, 10, 0), s0, s1);
        TestSupport.seed(url, TestSupport.SYMBOLS, TestSupport.FIRMS);
        try (Database db = Database.open(url, "sa", "", 1))
        {
            db.tx(c ->
            {
                Store.upsertCalendar(c, new Store.CalendarRow(20261123, false, null, null, null, null, null, null, "holiday"), 1);
                return null;
            });
        }
        final long cycle = 60_000L * MS;
        final ControlPlaneConfig cfg = config("a");
        cfg.calendarCycleSec = 60;
        cfg.schedulerLeadMs = 300_000; // longer than a cycle: only the shard's own day is ever pre-sent
        final ControlPlane a = start(cfg);
        final long t0 = at(20, 10, 0);
        runTo(t0 + 3 * cycle + 30_000 * MS, 100, a);
        assertEquals(20261126, s0.tradingDate());
        assertStates(s0, SHARD0, SymbolState.CONTINUOUS);
        a.kill();

        // a restart continues the same sequence (cycle 0 is in the database)
        final ControlPlane b = start(cfg);
        runTo(t0 + 5 * cycle + 30_000 * MS, 100, b);
        for (final ScriptedShard s : new ScriptedShard[] {s0, s1})
        {
            final List<String> rolls = s.received().stream().filter(x -> x.startsWith("ROLL")).toList();
            assertEquals(List.of("ROLL 20261120", "ROLL 20261124", "ROLL 20261125", "ROLL 20261126", "ROLL 20261127", "ROLL 20261130"),
                rolls);
            for (int k = 1; k <= 5; k++)
            {
                final long start = t0 + k * cycle;
                assertEquals(1, s.count("FIRE * AUCTION_CALL @" + (start + 3_000 * MS)), "opening auction of cycle " + k);
                assertEquals(1, s.count("FIRE * CONTINUOUS @" + (start + 9_000 * MS)), "continuous of cycle " + k);
                assertEquals(k < 5 ? 1 : 0, s.count("FIRE * CLOSED @" + (start + 48_000 * MS)), "close of cycle " + k);
            }
        }
        assertEquals(20261130, s1.tradingDate());
        assertStates(s1, SHARD1, SymbolState.CONTINUOUS);
        assertEquals(0.0, b.metrics().lateRolls(0));
        final Store.CalendarCycleRow row = b.db().read(Store::calendarCycle);
        assertEquals(20261120, row.firstDate());
        assertEquals(t0 / MS, row.anchorMs());
    }
}

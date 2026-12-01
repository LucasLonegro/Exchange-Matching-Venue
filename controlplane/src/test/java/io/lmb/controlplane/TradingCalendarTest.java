package io.lmb.controlplane;

import io.lmb.controlplane.TradingCalendar.Phase;
import io.lmb.controlplane.TradingCalendar.Transition;
import io.lmb.controlplane.db.Store;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TradingCalendarTest
{
    private static final long S = 1_000_000_000L;

    private static long utc(final int y, final int mo, final int d, final int h, final int mi)
    {
        return ZonedDateTime.of(y, mo, d, h, mi, 0, 0, ZoneOffset.UTC).toEpochSecond() * S;
    }

    private static String utcTimes(final List<Transition> day)
    {
        final StringBuilder b = new StringBuilder();
        for (final Transition t : day)
        {
            b.append(b.isEmpty() ? "" : " ").append(Instant.ofEpochSecond(t.epochNs() / S).atZone(ZoneOffset.UTC).toLocalTime());
        }
        return b.toString();
    }

    @Test
    void defaultIsAParisWeekdayCalendarWithEuronextLikePhases()
    {
        final TradingCalendar cal = TradingCalendar.from(new ControlPlaneConfig(), List.of());
        assertEquals("Europe/Paris", cal.zone().getId());
        // winter (CET, UTC+1): 07:00 07:15 09:00 17:30 17:35 19:00 local
        final List<Transition> mon = cal.day(LocalDate.of(2026, 11, 16));
        assertEquals(List.of(Phase.values()), mon.stream().map(Transition::phase).toList());
        assertEquals("06:00 06:15 08:00 16:30 16:35 18:00", utcTimes(mon));
        assertEquals(20261117, mon.get(5).rollToDate());
        assertTrue(cal.day(LocalDate.of(2026, 11, 21)).isEmpty(), "Saturday");
        assertTrue(cal.day(LocalDate.of(2026, 11, 22)).isEmpty(), "Sunday");
        assertEquals(20261123, cal.day(LocalDate.of(2026, 11, 20)).get(5).rollToDate(), "Friday rolls to Monday");
    }

    @Test
    void daylightSavingChangesInMarchAndOctober()
    {
        final TradingCalendar cal = TradingCalendar.from(new ControlPlaneConfig(), List.of());
        // 2027: summer time starts Sunday 28 March (02:00 -> 03:00), ends Sunday 31 October (03:00 -> 02:00)
        assertEquals("06:00 06:15 08:00 16:30 16:35 18:00", utcTimes(cal.day(LocalDate.of(2027, 3, 26))), "Friday, CET");
        assertEquals("05:00 05:15 07:00 15:30 15:35 17:00", utcTimes(cal.day(LocalDate.of(2027, 3, 29))), "Monday, CEST");
        assertEquals("05:00 05:15 07:00 15:30 15:35 17:00", utcTimes(cal.day(LocalDate.of(2027, 10, 29))), "Friday, CEST");
        assertEquals("06:00 06:15 08:00 16:30 16:35 18:00", utcTimes(cal.day(LocalDate.of(2027, 11, 1))), "Monday, CET");

        // across each change weekend: Friday's roll is the last transition until Monday's pre-open, then the day runs
        for (final int[] w : new int[][] {{3, 26, 29}, {10, 29, 11}})
        {
            final LocalDate fri = LocalDate.of(2027, w[0], w[1]);
            final LocalDate mon = fri.plusDays(3);
            final Transition roll = cal.day(fri).get(5);
            final Transition preOpen = cal.day(mon).get(0);
            assertEquals(TradingCalendar.yyyymmdd(mon), roll.rollToDate());
            assertEquals(List.of(), cal.between(roll.epochNs(), preOpen.epochNs() - 1));
            assertEquals(roll, cal.lastAtOrBefore(preOpen.epochNs() - 1));
            assertEquals(TradingCalendar.yyyymmdd(mon), cal.currentTradingDate(preOpen.epochNs() - 1));
            assertEquals(6, cal.between(preOpen.epochNs() - 1, cal.day(mon).get(5).epochNs()).size());
        }

        // a calendar that trades every day: the change days themselves keep local times (23 and 25 hour days)
        final ControlPlaneConfig every = new ControlPlaneConfig();
        every.calendarWeekdays = "MON,TUE,WED,THU,FRI,SAT,SUN";
        final TradingCalendar all = TradingCalendar.from(every, List.of(
            new Store.CalendarRow(20270328, true, "02:30", null, null, null, null, null, "no 02:30 that night"),
            new Store.CalendarRow(20271031, true, "02:30", null, null, null, null, null, "02:30 happens twice")));
        assertEquals("01:30 05:15 07:00 15:30 15:35 17:00", utcTimes(all.day(LocalDate.of(2027, 3, 28))),
            "02:30 does not exist: shifted to 03:30 CEST");
        assertEquals("00:30 06:15 08:00 16:30 16:35 18:00", utcTimes(all.day(LocalDate.of(2027, 10, 31))),
            "02:30 exists twice: the earlier one (CEST)");
        final long sat = all.day(LocalDate.of(2027, 3, 27)).get(5).epochNs();
        final long sun = all.day(LocalDate.of(2027, 3, 28)).get(5).epochNs();
        assertEquals(23 * 3600 * S, sun - sat, "Saturday's roll to Sunday's roll is 23 hours");
    }

    @Test
    void currentTradingDateFollowsTheRollAndDaysWithoutOne()
    {
        final ControlPlaneConfig cfg = new ControlPlaneConfig();
        final TradingCalendar cal = TradingCalendar.from(cfg, List.of(
            new Store.CalendarRow(20261118, true, null, null, null, null, null, "-", "no roll on Wednesday")));
        assertEquals(20261116, cal.currentTradingDate(utc(2026, 11, 16, 17, 0)), "after the close, before the roll");
        assertEquals(20261117, cal.currentTradingDate(utc(2026, 11, 16, 18, 0)), "after the roll");
        assertEquals(20261117, cal.currentTradingDate(utc(2026, 11, 17, 3, 0)), "overnight");
        assertEquals(20261118, cal.currentTradingDate(utc(2026, 11, 18, 23, 0)), "no roll: still Wednesday");
        assertEquals(20261119, cal.currentTradingDate(utc(2026, 11, 19, 6, 0)), "Thursday from its pre-open");
        assertEquals(20261123, cal.currentTradingDate(utc(2026, 11, 22, 12, 0)), "weekend: Monday");
        assertEquals(2, cal.tradingDaysBetween(20261113, 20261118), "Mon 16, Tue 17");
        assertEquals(0, cal.tradingDaysBetween(20261120, 20261123), "the weekend does not trade");
        assertEquals(-1, cal.tradingDaysBetween(0, 20261123));
    }

    @Test
    void compressedCalendarTradesOneDatePerCycle()
    {
        final ControlPlaneConfig cfg = new ControlPlaneConfig();
        final long anchor = utc(2026, 11, 20, 9, 0);
        final long cycle = 40 * S;
        // first date Saturday 21: cycle 0 is Monday 23 (a holiday override on Tuesday 24)
        final TradingCalendar cal = TradingCalendar.from(cfg, List.of(
            new Store.CalendarRow(20261124, false, null, null, null, null, null, null, "holiday"))).compressed(cycle, anchor,
            LocalDate.of(2026, 11, 21));
        assertTrue(cal.isCompressed());
        final List<Transition> first = cal.between(anchor - 1, anchor + cycle - 1);
        assertEquals(6, first.size());
        assertEquals(List.of(0L, 2L, 6L, 30L, 32L, 36L), first.stream().map(t -> (t.epochNs() - anchor) / S).toList());
        assertEquals(20261123, first.get(0).tradingDate());
        assertEquals(20261125, first.get(5).rollToDate(), "rolls past the holiday");
        assertEquals(0, cal.currentTradingDate(anchor - 1), "nothing before cycle 0");
        assertEquals(20261123, cal.currentTradingDate(anchor));
        assertEquals(20261125, cal.currentTradingDate(anchor + 36 * S));
        assertEquals(20261126, cal.currentTradingDate(anchor + 2 * cycle + 10 * S));
        assertEquals(20261127, cal.currentTradingDate(anchor + 3 * cycle + 10 * S));
        assertEquals(20261130, cal.currentTradingDate(anchor + 4 * cycle + 10 * S), "the weekend is skipped");
        assertEquals(Phase.CONTINUOUS, cal.lastAtOrBefore(anchor + 100 * cycle + 10 * S).phase());
        assertEquals(100 * 6, cal.between(anchor - 1, anchor + 100 * cycle - 1).size(), "100 days");
        assertEquals(1, cal.tradingDaysBetween(20261123, 20261126), "Wednesday 25");
    }
}

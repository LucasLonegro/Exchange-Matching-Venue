package io.lmb.controlplane;

import io.lmb.controlplane.TradingCalendar.Phase;
import io.lmb.controlplane.TradingCalendar.Transition;
import io.lmb.controlplane.TrackedCommand.Kind;
import io.lmb.controlplane.db.Store;
import io.lmb.sbe.SymbolState;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Sends each calendar state transition ahead of time (within leadMs of it) as a SymbolStateCommand with
 * effectiveTimeNs, so the transition itself is a cluster timer and replays identically. One shard-wide
 * command per shard, or per-symbol commands that skip symbols under an operator override (except CLOSE,
 * which applies to everyone). What was sent is recorded in {@code schedule_sent} in the same fenced
 * transaction as the commands, so a new leader never sends a transition twice. A transition is sent only to a
 * shard whose trading date is the transition's date: a stale shard never gets the new day's timers before its roll,
 * and a timer is never pending across a roll the scheduler sends.
 *
 * <p>Day roll has no timer form in the schema; it is level-triggered: any shard whose trading date is older than
 * the calendar's current trading date ({@link TradingCalendar#currentTradingDate}) gets DayRollover to that date,
 * whatever the time (its orders belong to a day that is over), once none of its timer commands is still active.
 * Rolls go straight to the current date (no intermediate rolls); one outside the scheduled DAY_ROLL window or past
 * missed trading days is logged and counted as late. A lost timer command is never re-sent late (it could apply out
 * of order); {@link Scheduler}'s enforcement brings symbols to {@link #enforcementTarget} once graceMs past the
 * transition instead, and holds a shard that is not on the current trading date.
 */
public final class CalendarScheduler
{
    private static final Logger LOG = LoggerFactory.getLogger(CalendarScheduler.class);

    private record SentRow(int date, String phase, int shardId, long correlationId, long effectiveNs)
    {
    }

    private TradingCalendar calendar;
    private long calendarRefVersion = -1;
    private Store.CalendarCycleRow cycle;
    private final Set<String> sent = new HashSet<>();
    private final List<SentRow> unsaved = new ArrayList<>();
    /** Shard -> the date of the last late roll counted in the metrics (once per shard and date per leader). */
    private final Map<Integer, Integer> lateCounted = new HashMap<>();

    public void onStepUp(final Engine engine)
    {
        calendarRefVersion = -1;
        sent.clear();
        unsaved.clear();
        lateCounted.clear();
        cycle = engine.config().calendarCycleSec > 0 ? compressedCycle(engine) : null;
        final TradingCalendar cal = calendar(engine);
        final long now = engine.clock().epochNs();
        final int wall = TradingCalendar.yyyymmdd(cal.localDate(now).minusDays(3));
        final int current = cal.currentTradingDate(now);
        final int from = current > 0 ? Math.min(wall, current) : wall;
        sent.addAll(engine.db().read(c -> Store.scheduleSentKeys(c, from)));
    }

    /**
     * The compressed calendar's cycle 0, from the database, or a new one starting now (first date: today, or the
     * latest shard trading date if a shard is already past today) when there is none or its cycle length differs.
     */
    private static Store.CalendarCycleRow compressedCycle(final Engine engine)
    {
        final long cycleMs = engine.config().calendarCycleSec * 1000L;
        final Store.CalendarCycleRow stored = engine.db().read(Store::calendarCycle);
        if (stored != null && stored.cycleMs() == cycleMs)
        {
            LOG.warn("COMPRESSED CALENDAR: one trading day every {} s since {} ms (cycle 0 = {})", cycleMs / 1000,
                stored.anchorMs(), stored.firstDate());
            return stored;
        }
        final long nowMs = engine.clock().epochMs();
        int first = TradingCalendar.yyyymmdd(TradingCalendar.from(engine.config(), engine.ref().calendar()).localDate(nowMs * 1_000_000L));
        for (int s = 0; s < engine.shardCount(); s++)
        {
            first = Math.max(first, engine.shard(s).tradingDate);
        }
        final Store.CalendarCycleRow row = new Store.CalendarCycleRow(cycleMs, nowMs - nowMs % 1000, first, nowMs);
        engine.fencedTx(c ->
        {
            Store.saveCalendarCycle(c, row);
            return null;
        });
        LOG.warn("COMPRESSED CALENDAR: new cycle 0 at {} ms trading {}, one trading day every {} s", row.anchorMs(), first,
            cycleMs / 1000);
        return row;
    }

    public TradingCalendar calendar(final Engine engine)
    {
        if (calendar == null || calendarRefVersion != engine.refVersion())
        {
            final TradingCalendar cal = TradingCalendar.from(engine.config(), engine.ref().calendar());
            calendar = cycle == null ? cal :
                cal.compressed(cycle.cycleMs() * 1_000_000L, cycle.anchorMs() * 1_000_000L, TradingCalendar.date(cycle.firstDate()));
            calendarRefVersion = engine.refVersion();
        }
        return calendar;
    }

    public void tick(final Engine engine)
    {
        final TradingCalendar cal = calendar(engine);
        final long now = engine.clock().epochNs();
        final long lead = engine.config().schedulerLeadMs * 1_000_000L;
        final int current = cal.currentTradingDate(now);
        engine.metrics().calendarTradingDate(current);
        for (final Transition t : cal.between(now, now + lead))
        {
            if (t.phase() == Phase.DAY_ROLL)
            {
                continue;
            }
            final Transition prev = cal.lastAtOrBefore(t.epochNs() - 1);
            if (t.phase() == Phase.PRE_OPEN && prev != null && prev.phase() == Phase.DAY_ROLL)
            {
                continue; // the rollover already leaves every symbol PRE_OPEN
            }
            for (int s = 0; s < engine.shardCount(); s++)
            {
                final String key = t.tradingDate() + ":" + t.phase() + ":" + s;
                final ShardState sh = engine.shard(s);
                // only to a shard on that day: a stale shard gets its roll first (and its timers after it, if still ahead)
                if (!sent.contains(key) && sh.ready() && sh.tradingDate == t.tradingDate() && !engine.tracker().hasActive("roll:" + s))
                {
                    scheduleOnShard(engine, s, t);
                    sent.add(key);
                }
            }
        }

        final Transition last = cal.lastAtOrBefore(now);
        if (current > 0)
        {
            for (int s = 0; s < engine.shardCount(); s++)
            {
                final ShardState sh = engine.shard(s);
                // a timer still pending for the shard's old day (due by now, see above) must fire or expire first,
                // so that it cannot apply after the roll
                if (sh.ready() && sh.tradingDate < current && !engine.tracker().hasActive("roll:" + s) &&
                    engine.tracker().nextActiveTimer(s, Long.MIN_VALUE) == Long.MAX_VALUE)
                {
                    roll(engine, cal, last, sh, current);
                }
            }
        }

        if (last != null && last.phase() == Phase.CLOSE)
        {
            final boolean auctionOverrides = engine.ref().symbols().stream().anyMatch(r -> "AUCTION_CALL".equals(r.operatorState()));
            if (auctionOverrides)
            {
                engine.fencedTx(c -> Store.clearOperatorState(c, "AUCTION_CALL", engine.clock().epochMs()));
                engine.reloadRefData();
            }
        }
    }

    private void roll(final Engine engine, final TradingCalendar cal, final Transition last, final ShardState sh, final int current)
    {
        final int s = sh.shardId;
        final Transition window = pendingRoll(cal, last);
        final int skipped = cal.tradingDaysBetween(sh.tradingDate, current);
        if (sh.tradingDate == 0)
        {
            LOG.info("first day roll of shard {} to {}", s, current);
        }
        else if (skipped > 0 || window == null || window.rollToDate() != current)
        {
            LOG.warn("shard {} rolled late: trading date {} -> {} ({} trading days skipped; calendar at {} {} of {})", s,
                sh.tradingDate, current, skipped, last == null ? "-" : last.phase(), last == null ? "" : TradingCalendar.date(
                last.tradingDate()), current);
            final Integer counted = lateCounted.put(s, current);
            if (counted == null || counted != current)
            {
                engine.metrics().lateRoll(s, skipped);
            }
        }
        else
        {
            LOG.info("day roll of shard {} to {}", s, current);
        }
        AdminExecutor.dayRoll(engine, s, current, "SCHEDULER", null);
    }

    /** The DAY_ROLL in force if no trading phase has started since it, else null. */
    private static Transition pendingRoll(final TradingCalendar cal, final Transition last)
    {
        if (last == null)
        {
            return null;
        }
        if (last.phase() == Phase.DAY_ROLL)
        {
            return last;
        }
        if (last.phase() == Phase.PRE_OPEN)
        {
            final Transition prev = cal.lastAtOrBefore(last.epochNs() - 1);
            return prev != null && prev.phase() == Phase.DAY_ROLL ? prev : null;
        }
        return null;
    }

    private void scheduleOnShard(final Engine engine, final int shardId, final Transition t)
    {
        final SymbolState target = t.phase().target;
        final List<Store.SymbolRow> eligible = new ArrayList<>();
        boolean anyOverride = false;
        for (final Store.SymbolRow r : engine.ref().symbols())
        {
            if (r.shardId() != shardId || !r.active())
            {
                continue;
            }
            if (r.operatorState() != null && target != SymbolState.CLOSED)
            {
                anyOverride = true;
            }
            else
            {
                eligible.add(r);
            }
        }
        final String base = "sched:" + t.tradingDate() + ":" + t.phase() + ":" + shardId;
        TrackedCommand first = null;
        if (!anyOverride)
        {
            first = issue(engine, shardId, -1, target, t, base);
        }
        else
        {
            for (final Store.SymbolRow r : eligible)
            {
                final TrackedCommand c = issue(engine, shardId, r.symbolId(), target, t, base + ":" + r.symbolId());
                first = first == null ? c : first;
            }
        }
        unsaved.add(new SentRow(t.tradingDate(), t.phase().name(), shardId, first == null ? 0 : first.correlationId, t.epochNs()));
    }

    /**
     * A calendar timer may apply until graceMs after its time (latestTimeNs), when enforcement takes over; a timer
     * that fires later (the shard was down across it) is rejected by the matcher and never opens a stale day.
     */
    private static TrackedCommand issue(final Engine engine, final int shardId, final int symbolId, final SymbolState target,
        final Transition t, final String key)
    {
        final long latestNs = t.epochNs() + engine.config().schedulerGraceMs * 1_000_000L;
        final TrackedCommand c = engine.issue(shardId, Kind.SYMBOL_STATE, key, "SCHEDULER",
            t.phase() + " " + t.tradingDate() + " -> " + target + (symbolId < 0 ? " all symbols" : " symbol " + symbolId) +
                " on shard " + shardId, t.epochNs(), null,
            corr -> Commands.symbolState(corr, symbolId < 0 ? Commands.ALL_SYMBOLS : symbolId, target, t.epochNs(), latestNs, 0));
        c.symbolId = symbolId;
        c.target = target;
        return c;
    }

    public void persistWithCommands(final Engine engine, final Connection c) throws SQLException
    {
        final long now = engine.clock().epochMs();
        for (final SentRow r : unsaved)
        {
            Store.insertScheduleSent(c, r.date(), r.phase(), r.shardId(), r.correlationId(), r.effectiveNs(), now);
        }
        unsaved.clear();
    }

    /** True if the shard's trading date is older than the calendar's current one (a day roll is owed to it). */
    public boolean stale(final Engine engine, final ShardState sh)
    {
        final int current = calendar(engine).currentTradingDate(engine.clock().epochNs());
        return current > 0 && sh.tradingDate < current;
    }

    /**
     * The state the calendar wants for this shard now, or null within graceMs of a transition (its timer may not have
     * fired / been observed yet) or while the shard is not on the current trading date (stale: its roll comes first;
     * ahead after a manual roll: it waits in PRE_OPEN for the calendar).
     */
    public SymbolState enforcementTarget(final Engine engine, final ShardState sh)
    {
        final TradingCalendar cal = calendar(engine);
        final long now = engine.clock().epochNs();
        final Transition last = cal.lastAtOrBefore(now);
        if (last == null || now - last.epochNs() < engine.config().schedulerGraceMs * 1_000_000L)
        {
            return null;
        }
        if (sh.tradingDate != cal.currentTradingDate(now))
        {
            return null;
        }
        return last.state();
    }
}

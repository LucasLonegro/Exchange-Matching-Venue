package io.lmb.archiver;

import io.prometheus.metrics.core.metrics.CounterWithCallback;
import io.prometheus.metrics.core.metrics.GaugeWithCallback;
import io.prometheus.metrics.model.registry.PrometheusRegistry;

import java.util.Map;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.ToLongFunction;

/** Counters of the archiver per (shard, member), exported through Prometheus callbacks. Prefix {@code lmb_archiver_}. */
public final class ArchiverMetrics
{
    /** One member's counters. */
    public static final class Member
    {
        public final AtomicLong lastArchivedDate = new AtomicLong();
        public final AtomicLong pendingUnits = new AtomicLong();
        public final AtomicLong uploadedBytes = new AtomicLong();
        public final AtomicLong uploadedObjects = new AtomicLong();
        public final AtomicLong alreadyPresent = new AtomicLong();
        public final AtomicLong failures = new AtomicLong();
        public final AtomicLong conflicts = new AtomicLong();
        public final AtomicLong sourceChanged = new AtomicLong();
        public final AtomicLong lastSuccessMs = new AtomicLong();
    }

    public final AtomicLong backoffMs = new AtomicLong();
    public final AtomicLong inWindow = new AtomicLong();
    private final Map<String, Member> members = new ConcurrentSkipListMap<>();

    public Member member(final MemberDir m)
    {
        return members.computeIfAbsent(m.shardId() + "/" + m.memberId(), k -> new Member());
    }

    public void register(final PrometheusRegistry r)
    {
        gauge(r, "lmb_archiver_last_archived_date", "Latest trading date (yyyymmdd) archived and confirmed in the ledger",
            m -> m.lastArchivedDate.get());
        gauge(r, "lmb_archiver_pending_units", "Closed units not yet in the member's ledger (last round)",
            m -> m.pendingUnits.get());
        counter(r, "lmb_archiver_uploaded_bytes", "Compressed bytes uploaded", m -> m.uploadedBytes.get());
        counter(r, "lmb_archiver_uploaded_objects", "Objects uploaded", m -> m.uploadedObjects.get());
        counter(r, "lmb_archiver_already_present_objects", "Units found in the bucket with the same content-sha256",
            m -> m.alreadyPresent.get());
        counter(r, "lmb_archiver_failures", "Store errors (the round stops and backs off)", m -> m.failures.get());
        counter(r, "lmb_archiver_conflicts", "Units whose key holds different content (not confirmed: purge held)",
            m -> m.conflicts.get());
        counter(r, "lmb_archiver_source_changed", "Units skipped because the member's files changed while read",
            m -> m.sourceChanged.get());
        gauge(r, "lmb_archiver_last_success_timestamp_seconds", "Wall clock of the last confirmed unit",
            m -> m.lastSuccessMs.get() / 1000);
        GaugeWithCallback.builder().name("lmb_archiver_backoff_seconds").help("Current store error backoff (0 = none)")
            .callback(cb -> cb.call(backoffMs.get() / 1000.0)).register(r);
        GaugeWithCallback.builder().name("lmb_archiver_in_window").help("1 while uploads are allowed by the window")
            .callback(cb -> cb.call(inWindow.get())).register(r);
    }

    private void gauge(final PrometheusRegistry r, final String name, final String help, final ToLongFunction<Member> f)
    {
        GaugeWithCallback.builder().name(name).help(help).labelNames("shard", "member")
            .callback(cb -> members.forEach((k, m) -> cb.call(f.applyAsLong(m), k.split("/")[0], k.split("/")[1])))
            .register(r);
    }

    private void counter(final PrometheusRegistry r, final String name, final String help, final ToLongFunction<Member> f)
    {
        CounterWithCallback.builder().name(name).help(help).labelNames("shard", "member")
            .callback(cb -> members.forEach((k, m) -> cb.call(f.applyAsLong(m), k.split("/")[0], k.split("/")[1])))
            .register(r);
    }
}

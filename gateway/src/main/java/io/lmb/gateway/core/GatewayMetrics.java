package io.lmb.gateway.core;

import io.prometheus.metrics.core.datapoints.CounterDataPoint;
import io.prometheus.metrics.core.datapoints.GaugeDataPoint;
import io.prometheus.metrics.core.metrics.Counter;
import io.prometheus.metrics.core.metrics.Gauge;
import io.prometheus.metrics.model.registry.PrometheusRegistry;
import org.HdrHistogram.Histogram;

/**
 * Prometheus metrics of one gateway (own registry, so several gateways can live in one JVM).
 * Counters are thread-safe; the latency histogram is recorded and published on the core thread.
 */
public final class GatewayMetrics
{
    private final PrometheusRegistry registry = new PrometheusRegistry();
    private final CounterDataPoint[] requestsByKind = new CounterDataPoint[OrderRequest.Kind.values().length];
    private final CounterDataPoint[] rejectsByReason = new CounterDataPoint[Reject.VALUES.length];
    private final GaugeDataPoint[] inflightDepth;
    private final CounterDataPoint resubmitTimeout;
    private final CounterDataPoint resubmitReconnect;
    private final CounterDataPoint abandoned;
    private final CounterDataPoint reportsLive;
    private final CounterDataPoint reportsPossDup;
    private final CounterDataPoint slowConsumerDisconnects;
    private final CounterDataPoint cancelOnDisconnect;
    private final CounterDataPoint resendsAnsweredFromCache;
    private final GaugeDataPoint codPending;
    private final CounterDataPoint streamTooOld;
    private final CounterDataPoint resumeClamped;
    private final CounterDataPoint dayRolls;
    private final GaugeDataPoint orderCacheKeys;
    private final CounterDataPoint authFailures;
    private final CounterDataPoint accessRevocations;
    private final GaugeDataPoint sessionsConnected;
    private final GaugeDataPoint catchupStreams;
    private final GaugeDataPoint latencyP50;
    private final GaugeDataPoint latencyP99;
    private final GaugeDataPoint latencyP999;
    private final GaugeDataPoint latencyMax;
    private final Histogram latency = new Histogram(60_000_000_000L, 3);
    private final Counter rejects;

    public GatewayMetrics(final int shardCount)
    {
        final Counter requests = Counter.builder().name("lmb_gateway_requests_total")
            .help("Client requests received, by type").labelNames("type").register(registry);
        for (final OrderRequest.Kind k : OrderRequest.Kind.values())
        {
            requestsByKind[k.ordinal()] = requests.labelValues(k.name());
        }
        rejects = Counter.builder().name("lmb_gateway_rejects_total")
            .help("Requests refused by the gateway before reaching a shard, by reason").labelNames("reason").register(registry);
        for (final Reject r : Reject.VALUES)
        {
            rejectsByReason[r.ordinal()] = rejects.labelValues(r.name());
        }
        final Gauge depth = Gauge.builder().name("lmb_gateway_inflight_depth")
            .help("Commands queued or in flight per shard").labelNames("shard").register(registry);
        inflightDepth = new GaugeDataPoint[shardCount];
        for (int s = 0; s < shardCount; s++)
        {
            inflightDepth[s] = depth.labelValues(Integer.toString(s));
        }
        final Counter resubmits = Counter.builder().name("lmb_gateway_resubmits_total")
            .help("Commands resubmitted with possResend=TRUE").labelNames("cause").register(registry);
        resubmitTimeout = resubmits.labelValues("timeout");
        resubmitReconnect = resubmits.labelValues("reconnect");
        abandoned = Counter.builder().name("lmb_gateway_inflight_abandoned_total")
            .help("In-flight commands given up after the maximum number of attempts").register(registry);
        final Counter reports = Counter.builder().name("lmb_gateway_reports_out_total")
            .help("Execution reports delivered to clients").labelNames("poss_dup").register(registry);
        reportsLive = reports.labelValues("false");
        reportsPossDup = reports.labelValues("true");
        slowConsumerDisconnects = Counter.builder().name("lmb_gateway_slow_consumer_disconnects_total")
            .help("Sessions disconnected because they did not read their reports").register(registry);
        cancelOnDisconnect = Counter.builder().name("lmb_gateway_cancel_on_disconnect_total")
            .help("Cancel-on-disconnect mass cancels issued (one per shard)").register(registry);
        codPending = Gauge.builder().name("lmb_gateway_cancel_on_disconnect_pending")
            .help("Disconnected sessions whose cancel-on-disconnect waits for its time window").register(registry);
        authFailures = Counter.builder().name("lmb_gateway_auth_failures_total")
            .help("Logons and queries refused for bad or insufficient credentials").register(registry);
        accessRevocations = Counter.builder().name("lmb_gateway_access_revocations_total")
            .help("Connections ended because their key was revoked or expired or their session or firm disabled")
            .register(registry);
        resendsAnsweredFromCache = Counter.builder().name("lmb_gateway_resends_from_cache_total")
            .help("Possible resends whose outcome was already known and not resubmitted").register(registry);
        streamTooOld = Counter.builder().name("lmb_gateway_stream_too_old_total")
            .help("Live event stream readers reopened at the day start because their position was no longer retained")
            .register(registry);
        resumeClamped = Counter.builder().name("lmb_gateway_resume_clamped_total")
            .help("Resume or catch-up cursors moved to the first retained event (older events purged)").register(registry);
        dayRolls = Counter.builder().name("lmb_gateway_day_rolls_total")
            .help("DayRolled events seen on the live streams (per-day state dropped)").register(registry);
        orderCacheKeys = Gauge.builder().name("lmb_gateway_order_cache_keys")
            .help("Keys in the order cache (current trading day only)").register(registry);
        sessionsConnected = Gauge.builder().name("lmb_gateway_sessions_connected")
            .help("Logged-on sessions").register(registry);
        catchupStreams = Gauge.builder().name("lmb_gateway_catchup_streams")
            .help("Per-session event stream readers replaying for resume or slow consumers").register(registry);
        final Gauge lat = Gauge.builder().name("lmb_gateway_ack_latency_ns")
            .help("Gateway-in to report-out latency over the last interval (from the echoed gatewayInTsNs)")
            .labelNames("quantile").register(registry);
        latencyP50 = lat.labelValues("p50");
        latencyP99 = lat.labelValues("p99");
        latencyP999 = lat.labelValues("p999");
        latencyMax = lat.labelValues("max");
    }

    public PrometheusRegistry registry()
    {
        return registry;
    }

    void request(final OrderRequest.Kind kind)
    {
        requestsByKind[kind.ordinal()].inc();
    }

    void reject(final Reject reason)
    {
        rejectsByReason[reason.ordinal()].inc();
    }

    public long rejects(final Reject reason)
    {
        return (long)rejectsByReason[reason.ordinal()].get();
    }

    void inflightDepth(final int shard, final int depth)
    {
        inflightDepth[shard].set(depth);
    }

    void resubmit(final boolean reconnect)
    {
        (reconnect ? resubmitReconnect : resubmitTimeout).inc();
    }

    public long resubmits()
    {
        return (long)(resubmitTimeout.get() + resubmitReconnect.get());
    }

    void abandoned()
    {
        abandoned.inc();
    }

    void reportOut(final boolean possDup)
    {
        (possDup ? reportsPossDup : reportsLive).inc();
    }

    void slowConsumerDisconnect()
    {
        slowConsumerDisconnects.inc();
    }

    public long slowConsumerDisconnects()
    {
        return (long)slowConsumerDisconnects.get();
    }

    void cancelOnDisconnect()
    {
        cancelOnDisconnect.inc();
    }

    public long cancelOnDisconnects()
    {
        return (long)cancelOnDisconnect.get();
    }

    void streamTooOld()
    {
        streamTooOld.inc();
    }

    public long streamTooOldCount()
    {
        return (long)streamTooOld.get();
    }

    void resumeClamped()
    {
        resumeClamped.inc();
    }

    public long resumeClampedCount()
    {
        return (long)resumeClamped.get();
    }

    void dayRolled()
    {
        dayRolls.inc();
    }

    void orderCacheKeys(final int n)
    {
        orderCacheKeys.set(n);
    }

    public long orderCacheKeysNow()
    {
        return (long)orderCacheKeys.get();
    }

    void codPending(final int n)
    {
        codPending.set(n);
    }

    void authFailure()
    {
        authFailures.inc();
    }

    /** Thread-safe (counters are). */
    public void authFailureFromFrontEnd()
    {
        authFailures.inc();
    }

    public long authFailures()
    {
        return (long)authFailures.get();
    }

    void accessRevocation()
    {
        accessRevocations.inc();
    }

    public long accessRevocations()
    {
        return (long)accessRevocations.get();
    }

    /** Exports the access snapshot's version and age (time since the last successful poll). */
    public void bindAccess(final io.lmb.common.access.AccessDirectorySource source)
    {
        final long boundMs = System.currentTimeMillis();
        io.prometheus.metrics.core.metrics.GaugeWithCallback.builder().name("lmb_gateway_access_directory_age_seconds")
            .help("Seconds since the access snapshot was last confirmed with the access service (since start if never)")
            .callback(cb -> cb.call((System.currentTimeMillis() -
                (source.lastSuccessMs.get() == 0 ? boundMs : source.lastSuccessMs.get())) / 1000.0)).register(registry);
        io.prometheus.metrics.core.metrics.GaugeWithCallback.builder().name("lmb_gateway_access_directory_version")
            .help("Version of the access snapshot in force (0 = none)")
            .callback(cb -> cb.call(source.current() == null ? 0 : source.current().version())).register(registry);
        io.prometheus.metrics.core.metrics.CounterWithCallback.builder().name("lmb_gateway_access_poll_failures")
            .help("Failed polls of the access service").callback(cb -> cb.call(source.pollFailures.get())).register(registry);
    }

    void resendFromCache()
    {
        resendsAnsweredFromCache.inc();
    }

    void sessions(final int n)
    {
        sessionsConnected.set(n);
    }

    void catchups(final int n)
    {
        catchupStreams.set(n);
    }

    public long sessionsConnectedNow()
    {
        return (long)sessionsConnected.get();
    }

    public long catchupStreamsNow()
    {
        return (long)catchupStreams.get();
    }

    void recordLatency(final long ns)
    {
        if (ns > 0)
        {
            latency.recordValue(Math.min(ns, latency.getHighestTrackableValue()));
        }
    }

    /** Publishes the quantiles of the interval just ended and starts a new interval. */
    void publishLatency()
    {
        if (latency.getTotalCount() == 0)
        {
            return;
        }
        latencyP50.set(latency.getValueAtPercentile(50));
        latencyP99.set(latency.getValueAtPercentile(99));
        latencyP999.set(latency.getValueAtPercentile(99.9));
        latencyMax.set(latency.getMaxValue());
        latency.reset();
    }
}

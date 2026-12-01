package io.lmb.controlplane;

import io.lmb.api.VenueClients;
import io.lmb.common.SymbolDirectorySource;
import io.lmb.controlplane.db.Database;
import io.lmb.controlplane.db.Migrator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.concurrent.locks.LockSupport;

/**
 * One control plane instance: database (migrated), leadership lease, leader engine with its
 * duties, admin REST API and metrics. {@link #start(boolean)} with threads=false lets tests drive it
 * deterministically through {@link #step()}.
 */
public final class ControlPlane implements AutoCloseable
{
    private static final Logger LOG = LoggerFactory.getLogger(ControlPlane.class);
    public static final String LEASE_NAME = "controlplane";

    private final ControlPlaneConfig cfg;
    private final VenueClients venue;
    /** Shortest compressed-calendar cycle: its 10 % between CLOSE and DAY_ROLL must outlast a command timeout. */
    static final long MIN_CYCLE_SEC = 10;

    private final Clock clock;
    private Database db;
    private Metrics metrics;
    private LeaderLease lease;
    private Engine engine;
    private RiskBudgetAllocator allocator;
    private AdminExecutor admin;
    private Scheduler scheduler;
    private RestApi rest;
    private volatile boolean running;
    private Thread engineThread;
    private Thread leaseThread;

    public ControlPlane(final ControlPlaneConfig cfg, final VenueClients venue, final Clock clock)
    {
        this.cfg = cfg;
        this.venue = venue;
        this.clock = clock;
    }

    public void start(final boolean threads) throws IOException
    {
        if (cfg.calendarCycleSec != 0)
        {
            if (!cfg.allowDefaultTokens)
            {
                throw new IllegalStateException("lmb.controlplane.calendar.cycleSec is for tests only and needs allowDefaultTokens=true");
            }
            if (cfg.calendarCycleSec < MIN_CYCLE_SEC)
            {
                throw new IllegalStateException("lmb.controlplane.calendar.cycleSec must be 0 or at least " + MIN_CYCLE_SEC);
            }
            LOG.warn("**************************************************************************************");
            LOG.warn("COMPRESSED CALENDAR: one trading day every {} s (lmb.controlplane.calendar.cycleSec). TESTING ONLY:",
                cfg.calendarCycleSec);
            LOG.warn("real DayRollovers, closes and statements every cycle; never run this against a real venue.");
            LOG.warn("**************************************************************************************");
        }
        db = Database.open(cfg.dbUrl, cfg.dbUser, cfg.dbPassword, cfg.dbPoolSize);
        final int applied = Migrator.migrate(db);
        LOG.info("database {} ready ({} migrations applied)", db.dialect(), applied);
        if (SymbolDirectorySource.LOCAL_TOKEN.equals(cfg.serviceToken) && !cfg.allowDefaultTokens)
        {
            throw new IllegalStateException("lmb.controlplane.allowDefaultTokens=false: set lmb.controlplane.serviceToken");
        }
        if (cfg.operatorsFile == null && cfg.adminTokenDefaulted)
        {
            if (!cfg.allowDefaultTokens)
            {
                throw new IllegalStateException("lmb.controlplane.allowDefaultTokens=false: set lmb.controlplane.operatorsFile");
            }
            LOG.warn("lmb.controlplane.operatorsFile and adminToken not set; using the local default token");
        }
        metrics = new Metrics();
        metrics.start(cfg.metricsPort);
        rest = cfg.restPort >= 0 ? new RestApi(cfg, db, venue.shardCount(), clock, metrics) : null;
        final String url = rest == null ? null : "http://" + cfg.restHost + ":" + cfg.restPort;
        lease = new LeaderLease(db, LEASE_NAME, cfg.instanceId, url, clock, cfg.leaseTtlMs, cfg.leaseRenewMs, cfg.leaseMarginMs);
        engine = new Engine(cfg, db, venue, clock, lease, metrics);
        allocator = new RiskBudgetAllocator();
        admin = new AdminExecutor(allocator);
        engine.addDuty(admin);
        engine.addDuty(new Reconciler());
        scheduler = new Scheduler(new CalendarScheduler());
        admin.scheduler(scheduler);
        engine.addDuty(scheduler);
        engine.addDuty(allocator);
        if (rest != null)
        {
            rest.start(lease);
        }
        if (threads)
        {
            running = true;
            leaseThread = new Thread(() ->
            {
                while (running)
                {
                    lease.tick();
                    LockSupport.parkNanos(Math.max(10, cfg.leaseRenewMs / 5) * 1_000_000L);
                }
            }, "controlplane-lease-" + cfg.instanceId);
            engineThread = new Thread(() ->
            {
                while (running)
                {
                    engine.tick();
                    LockSupport.parkNanos(cfg.tickMs * 1_000_000L);
                }
                engine.close();
            }, "controlplane-engine-" + cfg.instanceId);
            leaseThread.setDaemon(true);
            engineThread.setDaemon(true);
            leaseThread.start();
            engineThread.start();
        }
    }

    /** Manual mode: one lease tick and one engine tick. */
    public void step()
    {
        lease.tick();
        engine.tick();
    }

    public Engine engine()
    {
        return engine;
    }

    public LeaderLease lease()
    {
        return lease;
    }

    public Database db()
    {
        return db;
    }

    public RestApi rest()
    {
        return rest;
    }

    public Metrics metrics()
    {
        return metrics;
    }

    /** Simulates a crash: stops everything without releasing the lease or persisting. */
    public void kill()
    {
        running = false;
        join();
        if (rest != null)
        {
            rest.stop();
        }
        metrics.close();
        db.close();
    }

    @Override
    public void close()
    {
        running = false;
        join();
        if (engineThread == null && engine != null)
        {
            engine.close();
        }
        if (lease != null)
        {
            lease.release();
        }
        if (rest != null)
        {
            rest.stop();
        }
        if (metrics != null)
        {
            metrics.close();
        }
        if (db != null)
        {
            db.close();
        }
    }

    private void join()
    {
        for (final Thread t : new Thread[] {engineThread, leaseThread})
        {
            if (t != null)
            {
                try
                {
                    t.join(5_000);
                }
                catch (final InterruptedException e)
                {
                    Thread.currentThread().interrupt();
                }
            }
        }
    }
}

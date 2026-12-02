package io.lmb.archiver;

import io.lmb.common.Config;
import io.lmb.common.Topology;
import io.lmb.objectstore.ObjectStore;
import io.lmb.objectstore.ObjectStores;
import io.prometheus.metrics.exporter.httpserver.HTTPServer;
import io.prometheus.metrics.model.registry.PrometheusRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Clock;

/**
 * Archiver process, one per host: uploads the closed units of the member directories of {@link ArchiverConfig} to
 * {@code lmb.archiver.bucket} through {@link ObjectStores#open} ({@code lmb.s3.*}). Reads the members' files read-only
 * and offline (no Aeron client); the members keep running. Prints {@code LMB_READY archiver <instance>} once the
 * store is open and the loop runs; SIGTERM abandons the content being built (tmp file removed) and waits up to
 * {@code lmb.archiver.stopTimeoutSec} for an upload in flight.
 */
public final class ArchiverMain
{
    private static final Logger LOG = LoggerFactory.getLogger(ArchiverMain.class);

    private ArchiverMain()
    {
    }

    public static void main(final String[] args) throws Exception
    {
        final int instance = Config.getInt("lmb.instance.id", 0);
        final Topology topology = Topology.load();
        final ArchiverConfig config = ArchiverConfig.load(topology, instance);
        final ObjectStore store = ObjectStores.open(k -> topology.get(k, null), config.bucket);
        final ArchiverMetrics metrics = new ArchiverMetrics();
        final Archiver archiver = new Archiver(config, store, Archiver.defaultSources(), metrics, Clock.systemUTC());
        HTTPServer server = null;
        if (config.metricsPort > 0)
        {
            final PrometheusRegistry registry = new PrometheusRegistry();
            metrics.register(registry);
            server = HTTPServer.builder().hostname(config.bindHost).port(config.metricsPort).registry(registry)
                .buildAndStart();
        }
        final HTTPServer metricsServer = server;
        final Thread worker = new Thread(archiver, "archiver");
        Runtime.getRuntime().addShutdownHook(new Thread(() ->
        {
            LOG.info("archiver {} shutting down", instance);
            archiver.stop();
            try
            {
                if (!archiver.awaitStopped(config.stopTimeoutMs))
                {
                    LOG.warn("archiver {}: upload still in flight after {} ms; abandoning it", instance,
                        config.stopTimeoutMs);
                }
            }
            catch (final InterruptedException e)
            {
                Thread.currentThread().interrupt();
            }
            store.close();
            if (metricsServer != null)
            {
                metricsServer.close();
            }
        }, "archiver-shutdown"));
        LOG.info("archiver {}: bucket {} ({}), members {}, poll {} s, window {}, tmp {}, metrics port {}", instance,
            config.bucket, store.getClass().getSimpleName(), config.memberDirs, config.pollMs / 1000, config.window,
            config.tmpDir, config.metricsPort);
        if (config.memberDirs.isEmpty())
        {
            LOG.warn("archiver {}: no member directory configured or found (lmb.archiver.memberDirs)", instance);
        }
        worker.start();
        System.out.println("LMB_READY archiver " + instance);
        System.out.flush();
        worker.join();
    }
}

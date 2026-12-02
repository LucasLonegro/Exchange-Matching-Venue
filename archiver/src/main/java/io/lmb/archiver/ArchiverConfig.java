package io.lmb.archiver;

import io.lmb.common.Topology;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

/** Archiver settings ({@code lmb.archiver.*}); the S3 settings are the {@code lmb.s3.*} keys of {@code ObjectStores}. */
public final class ArchiverConfig
{
    public int instance;
    /** Member directories served; see {@link #load}. */
    public List<MemberDir> memberDirs = new ArrayList<>();
    /** Directory to rescan each round when {@code lmb.archiver.memberDirs} was left empty; null when explicit. */
    public Path scanDir;
    public String bucket = "lmb-worm";
    public long pollMs = 60_000;
    public ArchiveWindow window = ArchiveWindow.parse("", ZoneId.of("Europe/Paris"));
    /** First retry delay after a store error; doubles up to {@link #maxBackoffMs}. */
    public long backoffMs = 5_000;
    public long maxBackoffMs = 300_000;
    /** Where objects are built before upload (emptied at start). */
    public Path tmpDir;
    /** How long SIGTERM waits for an upload in flight before abandoning it. */
    public long stopTimeoutMs = 30_000;
    public String bindHost = "0.0.0.0";
    /** Prometheus endpoint; 0 disables it. */
    public int metricsPort;

    /**
     * {@code lmb.archiver.memberDirs}: comma list of member directories; empty = every
     * {@code <lmb.data.dir>/cluster-node/shard-*-member-*} directory present at start (the members of this host).
     */
    public static ArchiverConfig load(final Topology t, final int instance)
    {
        final ArchiverConfig c = new ArchiverConfig();
        c.instance = instance;
        final Path dataDir = Path.of(t.get("lmb.data.dir", "./data")).toAbsolutePath();
        final String dirs = t.get("lmb.archiver.memberDirs", "").trim();
        if (dirs.isEmpty())
        {
            c.scanDir = dataDir.resolve("cluster-node");
            c.memberDirs = scan(c.scanDir);
        }
        else
        {
            for (final String d : dirs.split(","))
            {
                if (!d.isBlank())
                {
                    c.memberDirs.add(MemberDir.of(Path.of(d.trim())));
                }
            }
        }
        c.bucket = t.get("lmb.archiver.bucket", c.bucket);
        c.pollMs = t.getLong("lmb.archiver.pollSec", 60) * 1000;
        final ZoneId zone = ZoneId.of(t.get("lmb.archiver.zone", "Europe/Paris"));
        c.window = ArchiveWindow.parse(t.get("lmb.archiver.window", ""), zone);
        c.backoffMs = t.getLong("lmb.archiver.backoffSec", 5) * 1000;
        c.maxBackoffMs = t.getLong("lmb.archiver.maxBackoffSec", 300) * 1000;
        c.tmpDir = Path.of(t.get("lmb.archiver.tmpDir", dataDir.resolve("archiver").resolve("tmp").toString()))
            .toAbsolutePath();
        c.stopTimeoutMs = t.getLong("lmb.archiver.stopTimeoutSec", 30) * 1000;
        c.bindHost = t.get("lmb.archiver.bindHost", c.bindHost);
        final int basePort = t.getInt("lmb.archiver.metricsPort", 9830);
        c.metricsPort = basePort > 0 ? basePort + instance : 0;
        if (c.pollMs <= 0 || c.backoffMs <= 0 || c.maxBackoffMs < c.backoffMs)
        {
            throw new IllegalArgumentException("lmb.archiver.pollSec, backoffSec must be > 0 and maxBackoffSec >= backoffSec");
        }
        return c;
    }

    static List<MemberDir> scan(final Path clusterNodeDir)
    {
        final List<MemberDir> result = new ArrayList<>();
        if (!Files.isDirectory(clusterNodeDir))
        {
            return result;
        }
        try (Stream<Path> s = Files.list(clusterNodeDir))
        {
            s.filter(Files::isDirectory)
                .filter(p -> p.getFileName().toString().matches("shard-\\d+-member-\\d+"))
                .sorted()
                .forEach(p -> result.add(MemberDir.of(p)));
        }
        catch (final IOException e)
        {
            throw new UncheckedIOException(e);
        }
        return result;
    }

    /** Delay before the {@code failures}-th consecutive retry (1-based): backoff * 2^(n-1), capped. */
    long backoff(final int failures)
    {
        final int shift = Math.min(Math.max(failures - 1, 0), 20);
        return Math.min(maxBackoffMs, backoffMs << shift);
    }
}

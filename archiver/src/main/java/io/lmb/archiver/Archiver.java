package io.lmb.archiver;

import io.lmb.cluster.ArchiveLedger;
import io.lmb.objectstore.ObjectInfo;
import io.lmb.objectstore.ObjectStore;
import io.lmb.objectstore.PutOutcome;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.BufferedOutputStream;
import java.io.FilterOutputStream;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.DigestOutputStream;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import java.util.zip.GZIPOutputStream;

/**
 * Uploads every closed unit of the configured members to the archive bucket, oldest trading date first, and confirms
 * each in the member's {@code archived.log}: build a gzip tmp file (sha256 of the uncompressed content),
 * {@code putIfAbsent}, then append the ledger line on {@code UPLOADED} or {@code ALREADY_PRESENT}. {@code CONFLICT}
 * logs an ERROR, counts and moves on (no ledger line: the member keeps the data). A store error ends the round and
 * the loop backs off exponentially; member files that change while read skip that unit until the next round.
 * Never exits on its own.
 */
public final class Archiver implements Runnable
{
    private static final Logger LOG = LoggerFactory.getLogger(Archiver.class);

    /** What one round did. */
    public record Round(int uploaded, int alreadyPresent, int conflicts, int skipped, boolean storeError,
        boolean outsideWindow)
    {
    }

    private final ArchiverConfig config;
    private final ObjectStore store;
    private final List<UnitSource> sources;
    private final ArchiverMetrics metrics;
    private final Clock clock;
    private final CountDownLatch stopped = new CountDownLatch(1);
    private final Object sleep = new Object();
    private final Set<Path> seededMembers = new HashSet<>();
    private volatile boolean stopping;
    private int consecutiveFailures;

    public Archiver(final ArchiverConfig config, final ObjectStore store, final List<UnitSource> sources,
        final ArchiverMetrics metrics, final Clock clock) throws IOException
    {
        this.config = config;
        this.store = store;
        this.sources = List.copyOf(sources);
        this.metrics = metrics;
        this.clock = clock;
        Files.createDirectories(config.tmpDir);
        try (Stream<Path> s = Files.list(config.tmpDir))
        {
            for (final Path p : (Iterable<Path>)s::iterator)
            {
                if (p.getFileName().toString().endsWith(".tmp"))
                {
                    Files.deleteIfExists(p); // left by a crash
                }
            }
        }
        for (final MemberDir m : config.memberDirs)
        {
            seedMember(m);
        }
    }

    private void seedMember(final MemberDir m)
    {
        final ArchiverMetrics.Member mm = metrics.member(m);
        if (seededMembers.add(m.path()))
        {
            final ArchiveLedger ledger = ArchiveLedger.read(m.path());
            if (ledger.lines() > 0)
            {
                mm.lastArchivedDate.accumulateAndGet(ledger.lastArchivedDate(), Math::max);
                mm.lastSuccessMs.accumulateAndGet(ledger.lastModifiedMs(), Math::max);
            }
        }
    }

    /** The default sources: event days, then Raft log ranges and day snapshots. */
    public static List<UnitSource> defaultSources()
    {
        return List.of(new EventDays(), new RaftLogs());
    }

    /** The loop: a round every pollSec (inside the window); after a store error, a retry after the backoff. */
    @Override
    public void run()
    {
        try
        {
            while (!stopping)
            {
                long waitMs = config.pollMs;
                try
                {
                    final Round r = runOnce();
                    if (r.storeError())
                    {
                        consecutiveFailures++;
                        waitMs = config.backoff(consecutiveFailures);
                        metrics.backoffMs.set(waitMs);
                        LOG.warn("archive store error; retrying in {} s (failure {} in a row)", waitMs / 1000,
                            consecutiveFailures);
                    }
                    else
                    {
                        consecutiveFailures = 0;
                        metrics.backoffMs.set(0);
                    }
                }
                catch (final RuntimeException e)
                {
                    LOG.error("archiver round failed; next round in {} s", waitMs / 1000, e);
                }
                synchronized (sleep)
                {
                    if (!stopping)
                    {
                        sleep.wait(waitMs);
                    }
                }
            }
        }
        catch (final InterruptedException e)
        {
            Thread.currentThread().interrupt();
        }
        finally
        {
            stopped.countDown();
        }
    }

    /** Asks the loop to stop: the content being built is abandoned, an upload in flight may finish. */
    public void stop()
    {
        stopping = true;
        synchronized (sleep)
        {
            sleep.notifyAll();
        }
    }

    public boolean awaitStopped(final long timeoutMs) throws InterruptedException
    {
        return stopped.await(timeoutMs, TimeUnit.MILLISECONDS);
    }

    /** One pass over every member. */
    public Round runOnce()
    {
        int uploaded = 0;
        int present = 0;
        int conflicts = 0;
        int skipped = 0;
        final boolean open = config.window.isOpen(clock.instant());
        metrics.inWindow.set(open ? 1 : 0);
        if (!open)
        {
            return new Round(0, 0, 0, 0, false, true);
        }
        final List<MemberDir> members = config.scanDir != null ? ArchiverConfig.scan(config.scanDir) : config.memberDirs;
        for (final MemberDir member : members)
        {
            if (stopping)
            {
                return new Round(uploaded, present, conflicts, skipped, false, false);
            }
            seedMember(member);
            final ArchiverMetrics.Member mm = metrics.member(member);
            final List<ArchiveUnit> units;
            try
            {
                units = pending(member);
            }
            catch (final IOException e)
            {
                mm.failures.incrementAndGet();
                LOG.warn("{}: archive store listing failed: {}", member, e.toString());
                return new Round(uploaded, present, conflicts, skipped, true, false);
            }
            mm.pendingUnits.set(units.size() + waitingUnits(member));
            for (final ArchiveUnit unit : units)
            {
                if (stopping)
                {
                    return new Round(uploaded, present, conflicts, skipped, false, false);
                }
                if (!config.window.isOpen(clock.instant()))
                {
                    metrics.inWindow.set(0);
                    return new Round(uploaded, present, conflicts, skipped, false, true);
                }
                final PutOutcome outcome;
                try
                {
                    outcome = archive(unit);
                }
                catch (final SourceChangedException e)
                {
                    mm.sourceChanged.incrementAndGet();
                    skipped++;
                    LOG.warn("{} skipped this round: {}", unit, e.getMessage());
                    continue;
                }
                catch (final IOException | UncheckedIOException e)
                {
                    if (stopping)
                    {
                        LOG.info("{} abandoned: stopping ({})", unit, e.toString());
                        return new Round(uploaded, present, conflicts, skipped, false, false);
                    }
                    mm.failures.incrementAndGet();
                    LOG.warn("{} not archived: {}", unit, e.toString());
                    return new Round(uploaded, present, conflicts, skipped, true, false);
                }
                if (outcome == PutOutcome.CONFLICT)
                {
                    conflicts++;
                }
                else if (outcome == PutOutcome.UPLOADED)
                {
                    uploaded++;
                }
                else
                {
                    present++;
                }
                if (outcome != PutOutcome.CONFLICT)
                {
                    mm.pendingUnits.decrementAndGet();
                }
            }
        }
        return new Round(uploaded, present, conflicts, skipped, false, false);
    }

    private List<ArchiveUnit> pending(final MemberDir member) throws IOException
    {
        final ArchiveLedger ledger = ArchiveLedger.read(member.path());
        final List<ArchiveUnit> units = new ArrayList<>();
        for (final UnitSource s : sources)
        {
            try
            {
                units.addAll(s.pending(member, ledger, store));
            }
            catch (final SourceChangedException e)
            {
                // the member's other kinds still go
                metrics.member(member).sourceChanged.incrementAndGet();
                LOG.warn("{}: {} skipped this round: {}", member, s.getClass().getSimpleName(), e.getMessage());
            }
        }
        units.sort(Comparator.comparingInt(ArchiveUnit::tradingDate)); // stable: each source is oldest first
        return units;
    }

    private int waitingUnits(final MemberDir member)
    {
        int n = 0;
        for (final UnitSource s : sources)
        {
            n += s.waitingCount(member);
        }
        return n;
    }

    /** Builds, uploads and confirms one unit; returns the store's answer. */
    PutOutcome archive(final ArchiveUnit unit) throws IOException, SourceChangedException
    {
        final ArchiverMetrics.Member mm = metrics.member(unit.member());
        final Path tmp = Files.createTempFile(config.tmpDir, "unit-", ".tmp");
        try
        {
            final MessageDigest sha = sha256();
            try (OutputStream file = new StopCheck(new BufferedOutputStream(Files.newOutputStream(tmp), 1 << 16));
                GZIPOutputStream gzip = new GZIPOutputStream(file, 1 << 16);
                DigestOutputStream out = new DigestOutputStream(gzip, sha))
            {
                unit.writeContent(out);
            }
            final String contentSha = HexFormat.of().formatHex(sha.digest());
            final long size = Files.size(tmp);
            final PutOutcome outcome = store.putIfAbsent(unit.key(), tmp, contentSha, unit.metadata());
            switch (outcome)
            {
                case UPLOADED ->
                {
                    mm.uploadedObjects.incrementAndGet();
                    mm.uploadedBytes.addAndGet(size);
                    LOG.info("{} uploaded: {} ({} bytes, sha256 {})", unit, unit.key(), size, contentSha);
                }
                case ALREADY_PRESENT ->
                {
                    mm.alreadyPresent.incrementAndGet();
                    LOG.info("{} already in the bucket: {}", unit, unit.key());
                }
                case CONFLICT ->
                {
                    mm.conflicts.incrementAndGet();
                    String storedSha = "?";
                    try
                    {
                        storedSha = store.head(unit.key()).map(ObjectInfo::contentSha256).orElse("?");
                    }
                    catch (final IOException ignored)
                    {
                        // best-effort for the log message
                    }
                    LOG.error("{}: {}/{} already holds different content (stored sha256 {}, ours {}); not confirmed, " +
                        "the member keeps this data until this is resolved", unit, store.bucket(), unit.key(),
                        storedSha, contentSha);
                    return outcome;
                }
                default -> throw new IllegalStateException(outcome.toString());
            }
            unit.confirm(contentSha);
            mm.lastArchivedDate.accumulateAndGet(unit.tradingDate(), Math::max);
            mm.lastSuccessMs.set(clock.millis());
            return outcome;
        }
        finally
        {
            try
            {
                Files.deleteIfExists(tmp);
            }
            catch (final IOException ignored)
            {
                // never mask an in-flight exception
            }
        }
    }

    private static MessageDigest sha256()
    {
        try
        {
            return MessageDigest.getInstance("SHA-256");
        }
        catch (final NoSuchAlgorithmException e)
        {
            throw new IllegalStateException(e);
        }
    }

    /** Abandons the build (InterruptedIOException) once {@link #stop} was called. */
    private final class StopCheck extends FilterOutputStream
    {
        StopCheck(final OutputStream out)
        {
            super(out);
        }

        @Override
        public void write(final byte[] b, final int off, final int len) throws IOException
        {
            if (stopping)
            {
                throw new InterruptedIOException("archiver stopping");
            }
            out.write(b, off, len);
        }

        @Override
        public void write(final int b) throws IOException
        {
            if (stopping)
            {
                throw new InterruptedIOException("archiver stopping");
            }
            out.write(b);
        }
    }
}

package io.lmb.archiver;

import io.lmb.api.ShardStateMachineFactory;
import io.lmb.common.Config;
import io.lmb.common.Topology;
import io.lmb.objectstore.ObjectInfo;
import io.lmb.objectstore.ObjectStore;
import io.lmb.objectstore.ObjectStores;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Command-line archive verifier: replays archived snapshots, Raft logs, and event files directly from
 * {@code lmb.archiver.bucket} ({@link ArchiveReplay}) with no member directory or Aeron connection required.
 * Exit status: 0 = verified, 2 = divergence or snapshot mismatch, 1 = error.
 */
public final class ArchiveVerifyMain
{
    private static final Pattern SNAPSHOT = Pattern.compile(".*/snapshot-(\\d+)\\.gz");

    private ArchiveVerifyMain()
    {
    }

    public static void main(final String[] args)
    {
        System.exit(run(args));
    }

    static int run(final String[] args)
    {
        int onlyShard = -1;
        long fromSnapshot = -1;
        int recentDays = -1;
        boolean allowEmpty = false;
        String bucketOverride = null;
        try
        {
            for (int i = 0; i < args.length; i++)
            {
                switch (args[i])
                {
                    case "--shard" -> onlyShard = Integer.parseInt(args[++i]);
                    case "--from-snapshot" -> fromSnapshot = Long.parseLong(args[++i]);
                    case "--recent-days" -> recentDays = Integer.parseInt(args[++i]);
                    case "--bucket" -> bucketOverride = args[++i];
                    case "--allow-empty" -> allowEmpty = true;
                    default -> throw new IllegalArgumentException("unexpected argument " + args[i]);
                }
            }
            if (fromSnapshot >= 0 && recentDays > 0)
            {
                throw new IllegalArgumentException("--from-snapshot and --recent-days are mutually exclusive");
            }
            final Topology topology = Topology.load();
            final String bucket = bucketOverride != null ? bucketOverride :
                Config.get("lmb.archiver.bucket", topology.get("lmb.archiver.bucket", "lmb-worm"));
            final List<Integer> shards = new ArrayList<>();
            if (onlyShard >= 0)
            {
                shards.add(onlyShard);
            }
            else
            {
                for (int s = 0; s < topology.shardCount(); s++)
                {
                    shards.add(s);
                }
            }
            final ShardStateMachineFactory factory = ShardStateMachineFactory.load();
            final Path tmpBase = Path.of(Config.get("lmb.data.dir", System.getProperty("java.io.tmpdir")), "archive-verify");
            Files.createDirectories(tmpBase);

            boolean diverged = false;
            try (ObjectStore store = ObjectStores.open(k -> Config.get(k, topology.get(k, null)), bucket))
            {
                for (final int s : shards)
                {
                    final TreeSet<Long> snaps = listSnapshots(store, s);
                    if (snaps.isEmpty())
                    {
                        if (allowEmpty)
                        {
                            System.out.println("shard " + s + ": empty archive in " + bucket + " (skipped)");
                            continue;
                        }
                        throw new IllegalStateException("no archived snapshots for shard " + s + " in " + bucket);
                    }
                    final long startPos = chooseStart(snaps, fromSnapshot, recentDays);
                    final Path shardTmp = Files.createTempDirectory(tmpBase, "shard-" + s + "-");
                    try
                    {
                        final ArchiveReplay.Result res = ArchiveReplay.verify(store, s, startPos, factory, shardTmp);
                        System.out.println(res);
                        if (!res.ok())
                        {
                            diverged = true;
                        }
                    }
                    finally
                    {
                        Files.deleteIfExists(shardTmp);
                    }
                }
            }
            return diverged ? 2 : 0;
        }
        catch (final Exception e)
        {
            System.err.println("archive verify failed: " + e.getMessage());
            return 1;
        }
    }

    static TreeSet<Long> listSnapshots(final ObjectStore store, final int shardId) throws java.io.IOException
    {
        final TreeSet<Long> out = new TreeSet<>();
        for (final ObjectInfo o : store.list("raftlog/shard-" + shardId + "/"))
        {
            final Matcher m = SNAPSHOT.matcher(o.key());
            if (m.matches())
            {
                out.add(Long.parseLong(m.group(1)));
            }
        }
        return out;
    }

    static long chooseStart(final TreeSet<Long> snaps, final long fromSnapshot, final int recentDays)
    {
        if (fromSnapshot >= 0)
        {
            return fromSnapshot;
        }
        if (recentDays <= 0 || snaps.size() <= recentDays + 1)
        {
            return -1;
        }
        final List<Long> ordered = new ArrayList<>(snaps);
        return ordered.get(ordered.size() - 1 - recentDays);
    }
}

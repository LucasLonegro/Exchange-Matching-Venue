package io.lmb.cluster;

/**
 * Retention policy for closed event segments (the live segment is never purged). Only a prefix of the
 * segments (the oldest) is ever purged, so the stream a member holds stays one contiguous run. The
 * stricter rule wins.
 *
 * @param maxSegments keep at most this many closed segments; 0 = no limit
 * @param maxAgeMs    purge closed segments whose recording stopped longer ago than this; 0 = no limit
 * @param days        keep the closed segments of the last N trading days (by the day index); 0 = no limit
 * @param intervalNs  how often the policy is applied
 */
public record EventRetention(int maxSegments, long maxAgeMs, int days, long intervalNs)
{
    public static final EventRetention NONE = new EventRetention(0, 0, 0, 60_000_000_000L);

    public boolean enabled()
    {
        return maxSegments > 0 || maxAgeMs > 0 || days > 0;
    }

    /**
     * The eventSeq up to which closed segments may go by the day rule: the day start N days before the
     * latest one, so the N closed days before the current one stay. 0 = nothing to purge by days.
     *
     * @param dayStarts eventSeqs of the known DayRolled events, ascending
     * @param count     number of entries in the array
     */
    public long dayCutoffSeq(final long[] dayStarts, final int count)
    {
        if (days <= 0 || count <= days)
        {
            return 0;
        }
        return dayStarts[count - 1 - days];
    }

    /**
     * Number of oldest closed segments to purge.
     *
     * @param stopTimestampsMs stop time (epoch ms) of the closed segments, oldest first
     * @param lastSeqs         last eventSeq of the closed segments, oldest first
     * @param count            number of closed segments in the arrays
     * @param nowMs            current epoch ms
     * @param dayCutoffSeq     segments ending at or before this eventSeq are past the day limit
     *                         ({@link #dayCutoffSeq}); 0 = none
     */
    public int purgeCount(
        final long[] stopTimestampsMs, final long[] lastSeqs, final int count, final long nowMs, final long dayCutoffSeq)
    {
        int n = 0;
        if (maxSegments > 0 && count > maxSegments)
        {
            n = count - maxSegments;
        }
        if (maxAgeMs > 0)
        {
            int aged = 0;
            while (aged < count && nowMs - stopTimestampsMs[aged] > maxAgeMs)
            {
                aged++;
            }
            n = Math.max(n, aged);
        }
        if (days > 0 && dayCutoffSeq > 0)
        {
            int old = 0;
            while (old < count && lastSeqs[old] <= dayCutoffSeq)
            {
                old++;
            }
            n = Math.max(n, old);
        }
        return n;
    }
}

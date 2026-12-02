package io.lmb.archiver;

import io.lmb.cluster.ArchiveLedger;
import io.lmb.objectstore.ObjectStore;

import java.io.IOException;
import java.util.List;

/** Lists one kind of closed unit of a member. */
public interface UnitSource
{
    /**
     * The member's closed units not covered by {@code ledger}, oldest first. Reads the member's files afresh. A store
     * lookup failure is an IOException (store error); inconsistent member files are a {@link SourceChangedException}.
     */
    List<ArchiveUnit> pending(MemberDir member, ArchiveLedger ledger, ObjectStore store)
        throws IOException, SourceChangedException;

    /** Closed runs of this member that cannot be archived yet (e.g. waiting on a peer for their trading date). */
    default int waitingCount(final MemberDir member)
    {
        return 0;
    }
}

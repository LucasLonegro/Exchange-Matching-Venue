package io.lmb.archiver;

import java.io.IOException;
import java.io.OutputStream;
import java.util.Map;

/**
 * One object to put in the archive bucket for one member: built from the member's files, uploaded with
 * {@code putIfAbsent}, then confirmed in the member's {@code archived.log}. Event days ({@link EventDays}) are the
 * first kind; Raft log ranges and day snapshots plug in as further {@link UnitSource}s.
 */
public interface ArchiveUnit
{
    MemberDir member();

    /** {@code events}, {@code raft}, {@code snapshot}: metric and log label. */
    String kind();

    /** Trading date (yyyymmdd, 0 before the first roll) the content belongs to; units go oldest date first. */
    int tradingDate();

    /** Object key in the bucket. */
    String key();

    /** User metadata besides {@code content-sha256} (lower-case keys). */
    Map<String, String> metadata();

    /**
     * Writes the uncompressed content (the archiver gzips it and hashes these bytes). Throws
     * {@link SourceChangedException} when the member's files changed or are inconsistent: the unit is skipped this
     * round and listed again on the next one.
     */
    void writeContent(OutputStream out) throws IOException, SourceChangedException;

    /** Appends the confirmed object to the member's ledger. */
    void confirm(String contentSha256);
}

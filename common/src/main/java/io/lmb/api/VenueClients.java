package io.lmb.api;

import io.lmb.common.Topology;

import java.util.ServiceLoader;

/**
 * Entry point for every service that talks to the shards. Owns the shared transport resources
 * (media driver, Aeron client). cluster-client provides the production implementation;
 * testkit provides an in-memory one.
 */
public interface VenueClients extends AutoCloseable
{
    interface Provider
    {
        VenueClients connect(Topology topology, String clientName);
    }

    /** Production wiring: finds the provider on the classpath (lmb-cluster-client). */
    static VenueClients connect(final Topology topology, final String clientName)
    {
        return ServiceLoader.load(Provider.class).findFirst()
            .orElseThrow(() -> new IllegalStateException("no VenueClients.Provider on the classpath (is lmb-cluster-client present?)"))
            .connect(topology, clientName);
    }

    int shardCount();

    /** A new command client for the shard. The caller owns and closes it. */
    CommandClient commandClient(int shardId);

    /**
     * A new event stream reader delivering events with eventSeq > fromEventSeq, or from a start the member
     * resolves: {@link #LATEST} (the live edge), {@link #DAY_START} (the latest day start: the day-start
     * header first, then the day) or {@link #EARLIEST} (the first retained event). Use 0 for the start of
     * the stream (refused as too old once retention purged it). A resolved start becomes a plain eventSeq,
     * so a reconnect to another member continues by seq.
     */
    EventStreamClient eventStream(int shardId, long fromEventSeq);

    /** Start at the member's last event: only new events. */
    long LATEST = -1L;
    /** Start after the member's latest DayRolled (never before its first retained event). */
    long DAY_START = -2L;
    /** Start at the member's first retained event. */
    long EARLIEST = -3L;

    @Override
    void close();
}

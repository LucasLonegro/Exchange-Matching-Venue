package io.lmb.gateway;

import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.stub.MetadataUtils;
import io.lmb.gateway.grpc.GrpcFrontEnd;
import io.lmb.proto.orderentry.ExecType;
import io.lmb.proto.orderentry.ExecutionReport;
import io.lmb.proto.orderentry.GetOrderRequest;
import io.lmb.proto.orderentry.OrderQueryGrpc;
import io.lmb.proto.orderentry.SessionReject;
import io.lmb.sbe.DayRolloverEncoder;
import io.lmb.sbe.MessageHeaderEncoder;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.util.concurrent.TimeUnit;

import static io.lmb.gateway.TestClient.cursor;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Live readers start at the day start; per-day state is dropped at each roll; purged positions are recovered. */
class GatewayDayStartTest
{
    private final Fixture fx = new Fixture();
    private int tradingDate = 20260105;

    @AfterEach
    void tearDown()
    {
        fx.close();
    }

    private void rollAll()
    {
        tradingDate++;
        for (int shard = 0; shard < 2; shard++)
        {
            final UnsafeBuffer b = new UnsafeBuffer(new byte[64]);
            final DayRolloverEncoder e = new DayRolloverEncoder().wrapAndApplyHeader(b, 0, new MessageHeaderEncoder());
            e.correlationId(tradingDate).tradingDate(tradingDate);
            assertTrue(fx.inMemory.commandClient(shard).offer(b, 0, MessageHeaderEncoder.ENCODED_LENGTH + e.encodedLength()));
        }
    }

    private static boolean found(final Gateway g, final int firm, final long clOrdId, final String key) throws Exception
    {
        final ManagedChannel ch = NettyChannelBuilder.forAddress("127.0.0.1", g.grpcPort()).usePlaintext().build();
        try
        {
            final Metadata md = new Metadata();
            md.put(GrpcFrontEnd.API_KEY_HEADER, key);
            return OrderQueryGrpc.newBlockingStub(ch).withInterceptors(MetadataUtils.newAttachHeadersInterceptor(md))
                .getOrder(GetOrderRequest.newBuilder().setFirmId(firm).setClOrdId(clOrdId).build()).getFound();
        }
        finally
        {
            ch.shutdownNow().awaitTermination(2, TimeUnit.SECONDS);
        }
    }

    @Test
    void gatewayStartedAfterRollsWithOldDaysPurgedIsReadyWithTodaysOrdersOnly() throws Exception
    {
        final Gateway g1 = fx.gateway(1);
        final TestClient a = fx.alpha(g1);
        a.buy(1, "AAPL", 10, 19000);
        a.buy(2, "GOOG", 10, 17000);
        a.awaitReport(2, ExecType.EXEC_NEW);
        Fixture.await(() -> g1.metrics().orderCacheKeysNow() == 2, "two orders cached");

        rollAll();
        a.awaitReport(1, ExecType.EXEC_EXPIRED);
        a.awaitReport(2, ExecType.EXEC_EXPIRED);
        // the roll bounds the running gateway's cache: yesterday's orders (and their clOrdIds) are gone
        Fixture.await(() -> g1.metrics().orderCacheKeysNow() == 0, "cache emptied by the roll");
        assertFalse(found(g1, 100, 1, "alpha-key"));

        a.buy(3, "AAPL", 10, 19000);
        a.awaitReport(3, ExecType.EXEC_NEW);
        rollAll();
        a.buy(1, "MSFT", 5, 42000); // a clOrdId of an earlier day is new again today
        final ExecutionReport today = a.awaitReport(r -> r.getClOrdId() == 1 && r.getExecType() == ExecType.EXEC_NEW
            && r.getSymbol().equals("MSFT"));
        assertFalse(today.getPossDup());
        a.buy(4, "GOOG", 10, 17000);
        a.awaitReport(4, ExecType.EXEC_NEW);
        for (int shard = 0; shard < 2; shard++)
        {
            assertTrue(fx.inMemory.dayStart(shard) > 0);
            fx.inMemory.purgeBefore(shard, fx.inMemory.dayStart(shard) + 1); // older days no longer retained
        }

        // eventSeq 1 is gone: a gateway reading from 0 would never become ready
        final Gateway g2 = fx.gateway(2);
        assertTrue(g2.core().isReady());
        assertEquals(2, g2.metrics().orderCacheKeysNow(), "today's orders only");
        assertTrue(found(g2, 100, 1, "alpha-key"));
        assertTrue(found(g2, 100, 4, "alpha-key"));
        assertFalse(found(g2, 100, 3, "alpha-key"));
        assertFalse(found(g2, 100, 2, "alpha-key"));
    }

    @Test
    void liveReaderTooOldReopensAtTheDayStart() throws Exception
    {
        final Gateway g1 = fx.gateway(1);
        final Fixture.PausableVenue view = new Fixture.PausableVenue(fx.inMemory);
        final Gateway g2 = fx.gateway(Fixture.config(2), view);
        final TestClient a = fx.alpha(g1);
        a.buy(1, "AAPL", 10, 19000);
        a.awaitReport(1, ExecType.EXEC_NEW);
        Fixture.await(() -> g2.metrics().orderCacheKeysNow() == 1, "g2 sees the order");

        view.pause(0, true); // g2 partitioned from shard 0 longer than retention
        rollAll();
        a.buy(2, "AAPL", 10, 19000);
        a.awaitReport(2, ExecType.EXEC_NEW);
        rollAll();
        a.buy(3, "MSFT", 10, 42000);
        a.awaitReport(3, ExecType.EXEC_NEW);
        fx.inMemory.purgeBefore(0, fx.inMemory.dayStart(0) + 1);
        view.pause(0, false);

        Fixture.await(() -> g2.metrics().streamTooOldCount() == 1, "TOO_OLD seen and the reader reopened");
        Fixture.await(() -> g2.core().isReady(), "ready again after the catch-up");
        Fixture.await(() -> {
            try
            {
                return found(g2, 100, 3, "alpha-key");
            }
            catch (final Exception e)
            {
                return false;
            }
        }, "today's order seen after the reopen");
        assertFalse(found(g2, 100, 2, "alpha-key"));
        assertEquals(1, g2.metrics().streamTooOldCount(), "logged and counted once");

        final TestClient b = fx.beta(g2); // logons accepted again
        b.sell(1, "MSFT", 10, 42000);
        b.awaitReport(1, ExecType.EXEC_FILL);
    }

    @Test
    void resumeFromBeforeTheRetainedRangeIsClampedWithANotice() throws Exception
    {
        final Gateway g = fx.gateway(1);
        final TestClient a1 = fx.alpha(g);
        a1.buy(1, "AAPL", 10, 19000);
        final ExecutionReport ack = a1.awaitReport(1, ExecType.EXEC_NEW);
        a1.cancelStream();
        Fixture.await(() -> g.metrics().sessionsConnectedNow() == 0, "disconnect seen");

        rollAll();
        final TestClient b = fx.beta(g);
        b.buy(7, "AAPL", 1, 18000);
        b.awaitReport(7, ExecType.EXEC_NEW);
        final long dayStart = fx.inMemory.dayStart(0);
        fx.inMemory.purgeBefore(0, dayStart); // the EXPIRED report of order 1 is gone, the day start is kept

        final TestClient a2 = fx.client(g);
        a2.logon(100, 1001, "alpha-key", false, 2, cursor(0, ack.getEventSeq()));
        final SessionReject notice = a2.awaitReject(SessionReject.Reason.INVALID_FIELD);
        assertTrue(notice.getText().contains("no longer retained"), notice.getText());
        Fixture.await(() -> g.metrics().catchupStreamsNow() == 0, "catch-up finished instead of hanging");
        assertEquals(1, g.metrics().resumeClampedCount());

        a2.buy(2, "AAPL", 10, 19000);
        final ExecutionReport live = a2.awaitReport(2, ExecType.EXEC_NEW);
        assertFalse(live.getPossDup());
    }
}

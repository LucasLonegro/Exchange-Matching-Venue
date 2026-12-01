package io.lmb.posttrade.surveillance;

import io.lmb.common.Events;
import io.lmb.posttrade.PostTradeMetrics;
import io.lmb.api.SinkRunner;
import io.lmb.posttrade.TestVenue;
import io.lmb.sbe.ExecutionReportDecoder;
import io.lmb.sbe.Side;
import io.lmb.sbe.TradeDecoder;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SurveillanceSinkTest
{
    private static final Pattern KEY = Pattern.compile("^\\{\"shard\":(\\d+),\"eventSeq\":(\\d+),\"type\":\"(\\w+)\".*}$");

    private final TestVenue venue = new TestVenue(2).standardSetup();
    private final PostTradeMetrics metrics = new PostTradeMetrics();
    private final Path file = Path.of("target", "test-data", "surv-" + System.nanoTime(), "surveillance.jsonl");
    private SinkRunner runner;

    @AfterEach
    void tearDown()
    {
        if (runner != null)
        {
            runner.close();
        }
    }

    private void start()
    {
        runner = new SinkRunner(new SurveillanceSink(new JsonLinesOutput(file), 20, metrics), venue, 64, 50).start();
    }

    private void stop()
    {
        runner.close();
        runner = null;
    }

    private void awaitApplied()
    {
        TestVenue.await(() -> runner.lastEventSeq(0) == venue.venue.eventCount(0) &&
            runner.lastEventSeq(1) == venue.venue.eventCount(1), 10_000, "surveillance to apply every event");
    }

    private void trade()
    {
        venue.cross(0, 10_000, 5);
        venue.cross(1, 10_100, 7);
        final long id = venue.order(0, 100, Side.BUY, 9_000, 3);
        venue.cancel(0, 100, id);
    }

    /** "shard:eventSeq:type" of every ExecutionReport and Trade the venue emitted. */
    private Set<String> expected()
    {
        return expected(new long[2]);
    }

    /** The same, from eventSeq {@code from[shard]} on. */
    private Set<String> expected(final long[] from)
    {
        final Set<String> out = new HashSet<>();
        for (int s = 0; s < 2; s++)
        {
            for (long seq = Math.max(1, from[s]); seq <= venue.venue.eventCount(s); seq++)
            {
                final int t = Events.templateId(new UnsafeBuffer(venue.venue.event(s, seq)), 0);
                if (t == ExecutionReportDecoder.TEMPLATE_ID || t == TradeDecoder.TEMPLATE_ID)
                {
                    out.add(s + ":" + seq + ":" + (t == TradeDecoder.TEMPLATE_ID ? "Trade" : "ExecutionReport"));
                }
            }
        }
        return out;
    }

    /** Asserts the day files hold exactly the expected records, each once, every line a complete object. */
    private List<String> assertFile() throws IOException
    {
        return assertFile(expected());
    }

    /** Records (DayFile lines excluded) of every day file, oldest file first. */
    private List<String> records() throws IOException
    {
        final List<String> lines = new ArrayList<>();
        try (Stream<Path> files = Files.list(file.getParent()))
        {
            for (final Path p : files.filter(p -> p.getFileName().toString().matches("surveillance-\\d{8}\\.jsonl"))
                .sorted().toList())
            {
                Files.readAllLines(p, StandardCharsets.US_ASCII).stream()
                    .filter(l -> !l.contains("\"type\":\"DayFile\"")).forEach(lines::add);
            }
        }
        return lines;
    }

    private List<String> assertFile(final Set<String> expected) throws IOException
    {
        final List<String> lines = records();
        final List<String> keys = new ArrayList<>();
        for (final String line : lines)
        {
            final Matcher m = KEY.matcher(line);
            assertTrue(m.matches(), "malformed line: " + line);
            keys.add(m.group(1) + ":" + m.group(2) + ":" + m.group(3));
        }
        assertEquals(keys.size(), new HashSet<>(keys).size(), "a record was written twice");
        assertEquals(expected, new HashSet<>(keys));
        return lines;
    }

    private Path day(final int date)
    {
        return JsonLinesOutput.dayFile(file, date);
    }

    @Test
    void writesOneJsonLinePerReportAndTrade() throws IOException
    {
        trade();
        start();
        awaitApplied();
        stop();
        final List<String> lines = assertFile();
        final String tradeLine = lines.stream().filter(l -> l.contains("\"type\":\"Trade\"") && l.startsWith("{\"shard\":0,"))
            .findFirst().orElseThrow();
        assertTrue(tradeLine.contains("\"price\":10000") && tradeLine.contains("\"quantity\":5") &&
            tradeLine.contains("\"buyFirmId\":100") && tradeLine.contains("\"sellFirmId\":200"), tradeLine);
        assertTrue(lines.stream().anyMatch(l -> l.contains("\"execType\":\"CANCELED\"") && l.contains("\"firmId\":100")));
        assertTrue(lines.stream().anyMatch(l -> l.contains("\"execType\":\"NEW\"")), "every exec type is recorded");
        assertEquals(lines.size(), metrics.surveillanceRecords.get());
    }

    @Test
    void selfTradeCancelIsRecordedWithItsReason() throws IOException
    {
        venue.order(0, 100, Side.SELL, 10_000, 5);
        final long taker = venue.order(0, 100, Side.BUY, 10_000, 5); // crosses its own firm's resting sell
        start();
        awaitApplied();
        stop();
        final List<String> lines = assertFile();
        assertTrue(lines.stream().noneMatch(l -> l.contains("\"type\":\"Trade\"")), "no self trade printed");
        final List<String> cancels = lines.stream().filter(l -> l.contains("\"execType\":\"CANCELED\"")).toList();
        assertEquals(1, cancels.size(), cancels.toString());
        final String cancel = cancels.get(0);
        assertTrue(cancel.contains("\"cancelReason\":\"SELF_TRADE\"") && cancel.contains("\"clOrdId\":" + taker + ",") &&
            cancel.contains("\"firmId\":100") && cancel.contains("\"side\":\"BUY\""), cancel);
    }

    @Test
    void restartRecoversFromTheFileItselfAfterLostAndTornWrites() throws IOException
    {
        trade();
        start();
        awaitApplied();
        stop();
        final List<String> lines = assertFile();

        // simulate a crash: the last three records never reached the disk and the next one was half written
        final List<String> kept = lines.subList(0, lines.size() - 3);
        final String torn = lines.get(lines.size() - 3).substring(0, 25);
        Files.writeString(day(0), String.join("\n", kept) + "\n" + torn, StandardCharsets.US_ASCII,
            StandardOpenOption.TRUNCATE_EXISTING);

        venue.rewind = 5; // at-least-once redelivery from the stream must not duplicate either
        trade();
        start();
        awaitApplied();
        trade(); // live after the restart
        awaitApplied();
        stop();
        assertFile();
    }

    @Test
    void purgedEventsLeaveOneGapRecordAndTheFeedContinues() throws IOException
    {
        trade();
        start();
        awaitApplied();
        stop();
        final long last = records().stream().filter(l -> l.startsWith("{\"shard\":0,")).map(KEY::matcher)
            .filter(Matcher::matches).mapToLong(m -> Long.parseLong(m.group(2))).max().orElseThrow(); // file cursor
        trade(); // shard 0's part is lost
        final long first = venue.venue.eventCount(0) + 1;
        venue.cross(0, 10_000, 9);
        venue.purgeBefore(0, first);
        start();
        awaitApplied();
        assertEquals(1, runner.gaps.get());
        stop();
        final Set<String> expected = expected();
        expected.removeIf(k -> k.startsWith("0:") && Long.parseLong(k.split(":")[1]) > last &&
            Long.parseLong(k.split(":")[1]) < first);
        expected.add("0:" + (first - 1) + ":Gap");
        final List<String> lines = assertFile(expected);
        assertTrue(lines.contains("{\"shard\":0,\"eventSeq\":" + (first - 1) + ",\"type\":\"Gap\",\"fromSeq\":" +
            (last + 1) + ",\"toSeq\":" + (first - 1) + "}"), lines.toString());

        start(); // the gap record is the file cursor: a restart does not repeat it
        awaitApplied();
        stop();
        assertFile(expected);
    }

    /** The DayFile line of {@code shard} in {@code dayFile}. */
    private static long dayFileSeq(final Path dayFile, final int shard) throws IOException
    {
        final String prefix = "{\"shard\":" + shard + ",\"eventSeq\":";
        final String line = Files.readAllLines(dayFile).stream()
            .filter(l -> l.startsWith(prefix) && l.contains("\"type\":\"DayFile\"")).findFirst().orElseThrow();
        return Long.parseLong(line.substring(prefix.length(), line.indexOf(',', prefix.length())));
    }

    @Test
    void dayFilesSwitchAtDayRolledAndRestartReadsTheNewestFileOnly() throws IOException
    {
        trade();
        venue.roll(0, 20261201);
        trade(); // shard 1 lags: its records still go into the newest file
        venue.roll(1, 20261201);
        trade();
        start();
        awaitApplied();
        stop();
        assertFile();
        final List<String> head = Files.readAllLines(day(20261201)).subList(0, 2);
        assertTrue(head.stream().allMatch(l -> l.contains("\"type\":\"DayFile\",\"tradingDate\":20261201}")), head.toString());
        final long[] floor = {dayFileSeq(day(20261201), 0), dayFileSeq(day(20261201), 1)};
        assertTrue(floor[0] == venue.dayStart(0) || floor[1] == venue.dayStart(1), "the rolling shard's cursor");
        for (final String l : Files.readAllLines(day(0)))
        {
            for (int s = 0; s < 2; s++)
            {
                if (l.startsWith("{\"shard\":" + s + ","))
                {
                    final Matcher m = KEY.matcher(l);
                    assertTrue(m.matches() && Long.parseLong(m.group(2)) < venue.dayStart(s), "after the roll: " + l);
                }
            }
        }

        // restart mid-day: the old day's file is gone (archived) and the restart replays some events
        Files.delete(day(0));
        venue.rewind = 5;
        trade();
        start();
        awaitApplied();
        assertTrue(Files.exists(day(20261201)));
        venue.roll(0, 20261202); // live switch, shard 1 still on the previous day
        venue.roll(1, 20261202);
        trade();
        awaitApplied();
        stop();
        assertTrue(Files.exists(day(20261202)));
        assertFile(expected(new long[] {floor[0] + 1, floor[1] + 1}));
    }
}

package io.lmb.controlplane;

import io.lmb.controlplane.db.Store;
import io.lmb.testkit.InMemoryVenue;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.time.LocalTime;
import java.time.ZoneId;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/** scripts/lmb-calendar against a running control plane (REST on an ephemeral port). Skipped without python3. */
class CalendarScriptTest
{
    private static final String TOKEN = "calendar-test-token";
    private static final Path SCRIPT = Path.of("..", "scripts", "lmb-calendar").toAbsolutePath().normalize();

    private ControlPlane cp;

    @AfterEach
    void stop()
    {
        if (cp != null)
        {
            cp.close();
        }
    }

    private String run(final String... args) throws IOException, InterruptedException
    {
        final List<String> cmd = new java.util.ArrayList<>(List.of("python3", "-I", SCRIPT.toString()));
        cmd.addAll(List.of(args));
        final ProcessBuilder pb = new ProcessBuilder(cmd).redirectErrorStream(true);
        pb.environment().put("LMB_CONTROLPLANE_URL", "http://127.0.0.1:" + cp.rest().port());
        pb.environment().put("LMB_CONTROLPLANE_TOKEN", TOKEN);
        final Process p = pb.start();
        final String out = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertTrue(p.waitFor(30, TimeUnit.SECONDS));
        assertEquals(0, p.exitValue(), out);
        return out;
    }

    private static boolean python()
    {
        try
        {
            final Process p = new ProcessBuilder("python3", "--version").redirectErrorStream(true).start();
            return p.waitFor(10, TimeUnit.SECONDS) && p.exitValue() == 0;
        }
        catch (final IOException | InterruptedException e)
        {
            return false;
        }
    }

    private Map<Integer, Store.CalendarRow> rows()
    {
        return cp.db().read(Store::calendar).stream().collect(Collectors.toMap(Store.CalendarRow::tradingDate, r -> r));
    }

    @Test
    void loadsTheEuronextParisHolidaysIdempotently() throws Exception
    {
        assumeTrue(Files.isExecutable(SCRIPT) && python(), "python3 and scripts/lmb-calendar");
        final ControlPlaneConfig cfg = TestSupport.config(TestSupport.h2Url("calscript"), TestSupport.dataDir(), "cal-0");
        cfg.restHost = "127.0.0.1";
        cfg.restPort = 0;
        cfg.adminToken = TOKEN;
        cfg.adminTokenDefaulted = false;
        cp = new ControlPlane(cfg, new InMemoryVenue(System.currentTimeMillis() * 1_000_000L, new ScriptedShard(0, null),
            new ScriptedShard(1, null)), Clock.system());
        cp.start(true);

        final String dry = run("holidays", "--year", "2027", "--dry-run");
        assertEquals(5, dry.lines().filter(l -> l.startsWith("would set")).count(), dry);
        assertTrue(rows().isEmpty(), "dry run writes nothing");

        final String load = run("holidays", "--year", "2027");
        assertEquals(5, load.lines().filter(l -> l.startsWith("set ") && l.endsWith("COMPLETED")).count(), load);
        final Map<Integer, Store.CalendarRow> r = rows();
        assertEquals(List.of(20270101, 20270326, 20270329, 20271224, 20271231), r.keySet().stream().sorted().toList(),
            "1 May (Sat), 25 Dec (Sat) and 26 Dec (Sun) 2027 are weekends");
        assertFalse(r.get(20270326).tradingDay(), "Good Friday");
        assertFalse(r.get(20270329).tradingDay(), "Easter Monday");
        assertTrue(r.get(20271224).tradingDay());
        assertEquals("14:00", r.get(20271224).closeAuction());
        assertEquals("14:05", r.get(20271231).closeTime());
        assertEquals(null, r.get(20271231).continuous());

        final String again = run("holidays", "--year", "2027");
        assertEquals(5, again.lines().filter(l -> l.startsWith("ok ")).count(), again);
        assertTrue(again.contains("0 date(s) changed"), again);

        // a changed half day is put back
        run("set", "20271224", "--close-auction", "15:00", "--close", "15:05");
        assertTrue(run("holidays", "--year", "2027").contains("1 date(s) changed"));
        assertEquals("14:00", rows().get(20271224).closeAuction());

        run("set", "20270614", "--closed", "--note", "drill");
        assertTrue(run("list", "--year", "2027").contains("20270614 Mon  closed"));
        run("delete", "20270614");
        assertFalse(rows().containsKey(20270614));

        // the loaded overrides drive the calendar: Good Friday rolls Thursday to Tuesday, the half day closes at 14:05
        final TradingCalendar cal = TradingCalendar.from(cfg, cp.db().read(Store::calendar));
        assertEquals(20270330, cal.day(LocalDate.of(2027, 3, 25)).get(5).rollToDate());
        final long close = cal.day(LocalDate.of(2027, 12, 24)).get(4).epochNs();
        assertEquals(LocalTime.of(14, 5), java.time.Instant.ofEpochSecond(0, close).atZone(ZoneId.of("Europe/Paris")).toLocalTime());
    }
}

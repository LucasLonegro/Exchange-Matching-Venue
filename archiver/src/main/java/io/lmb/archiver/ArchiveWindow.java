package io.lmb.archiver;

import java.time.Instant;
import java.time.LocalTime;
import java.time.ZoneId;
import java.time.format.DateTimeParseException;

/** Daily upload window {@code HH:mm-HH:mm} in a zone; may cross midnight; empty = always open. */
public record ArchiveWindow(LocalTime start, LocalTime end, ZoneId zone)
{
    public static ArchiveWindow parse(final String text, final ZoneId zone)
    {
        if (text == null || text.isBlank())
        {
            return new ArchiveWindow(null, null, zone);
        }
        final String[] parts = text.trim().split("-");
        try
        {
            if (parts.length == 2)
            {
                final LocalTime s = LocalTime.parse(parts[0].trim());
                final LocalTime e = LocalTime.parse(parts[1].trim());
                if (!s.equals(e))
                {
                    return new ArchiveWindow(s, e, zone);
                }
            }
        }
        catch (final DateTimeParseException ignored)
        {
            // reported below
        }
        throw new IllegalArgumentException("lmb.archiver.window must be HH:mm-HH:mm with different ends: '" + text + "'");
    }

    public boolean always()
    {
        return start == null;
    }

    /** True if uploads may run at {@code now}: {@code start <= t < end}, wrapping past midnight when end < start. */
    public boolean isOpen(final Instant now)
    {
        if (always())
        {
            return true;
        }
        final LocalTime t = now.atZone(zone).toLocalTime();
        return start.isBefore(end) ? !t.isBefore(start) && t.isBefore(end) : !t.isBefore(start) || t.isBefore(end);
    }

    @Override
    public String toString()
    {
        return always() ? "always" : start + "-" + end + " " + zone;
    }
}

package io.lmb.archiver;

import java.nio.file.Path;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** A cluster member directory ({@code <dataDir>/cluster-node/shard-S-member-M}) served by this archiver. */
public record MemberDir(Path path, int shardId, int memberId)
{
    private static final Pattern NAME = Pattern.compile("shard-(\\d+)-member-(\\d+)");

    /** Shard and member from the directory name; IllegalArgumentException if it does not follow the layout. */
    public static MemberDir of(final Path path)
    {
        final Path abs = path.toAbsolutePath().normalize();
        final Path name = abs.getFileName();
        final Matcher m = NAME.matcher(name == null ? "" : name.toString());
        if (!m.matches())
        {
            throw new IllegalArgumentException("member directory " + abs + " is not named shard-<S>-member-<M>");
        }
        return new MemberDir(abs, Integer.parseInt(m.group(1)), Integer.parseInt(m.group(2)));
    }

    @Override
    public String toString()
    {
        return "shard " + shardId + " member " + memberId + " (" + path + ")";
    }
}

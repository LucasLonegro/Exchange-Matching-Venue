package io.lmb.objectstore;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Locale;
import java.util.Map;
import java.util.function.Function;
import java.util.regex.Pattern;

/** Opens the configured {@link ObjectStore}, plus helpers shared by the implementations and their callers. */
public final class ObjectStores
{
    private static final Pattern SHA256_HEX = Pattern.compile("[0-9a-f]{64}");
    private static final Pattern META_KEY = Pattern.compile("[a-z0-9][a-z0-9-]*");
    private static final Pattern BUCKET = Pattern.compile("[a-zA-Z0-9][a-zA-Z0-9._-]*");

    private ObjectStores()
    {
    }

    /**
     * {@code lmb.s3.localDir} set: a {@link FileObjectStore} on {@code <localDir>/<bucket>} (no SDK calls);
     * otherwise an {@link S3ObjectStore} from {@link S3Settings#from}.
     *
     * @param config key lookup, e.g. {@code k -> Config.get(k, null)} or the topology's lookup.
     */
    public static ObjectStore open(final Function<String, String> config, final String bucket) throws IOException
    {
        final String localDir = S3Settings.value(config, "lmb.s3.localDir");
        if (localDir != null)
        {
            return new FileObjectStore(Path.of(localDir), bucket);
        }
        return new S3ObjectStore(S3Settings.from(config), bucket);
    }

    /**
     * System property, then environment ({@code lmb.s3.partSizeMb -> LMB_S3_PARTSIZEMB}): the rule of
     * {@code io.lmb.common.Config}, for callers without lmb-common.
     */
    public static Function<String, String> systemConfig()
    {
        return key ->
        {
            final String sys = System.getProperty(key);
            return sys != null ? sys : System.getenv(key.toUpperCase(Locale.ROOT).replace('.', '_').replace('-', '_'));
        };
    }

    /** Hex SHA-256 of a file's bytes. */
    public static String sha256(final Path file) throws IOException
    {
        final MessageDigest digest = newSha256();
        final byte[] buf = new byte[1 << 16];
        try (InputStream in = Files.newInputStream(file))
        {
            int n;
            while ((n = in.read(buf)) > 0)
            {
                digest.update(buf, 0, n);
            }
        }
        return HexFormat.of().formatHex(digest.digest());
    }

    static MessageDigest newSha256()
    {
        try
        {
            return MessageDigest.getInstance("SHA-256");
        }
        catch (final NoSuchAlgorithmException ex)
        {
            throw new IllegalStateException(ex);
        }
    }

    static void checkBucket(final String bucket)
    {
        if (bucket == null || !BUCKET.matcher(bucket).matches())
        {
            throw new IllegalArgumentException("bad bucket name: " + bucket);
        }
    }

    static void checkPut(final String key, final String contentSha256, final Map<String, String> metadata)
    {
        checkKey(key);
        if (contentSha256 == null || !SHA256_HEX.matcher(contentSha256).matches())
        {
            throw new IllegalArgumentException("contentSha256 must be 64 lower-case hex chars, key " + key);
        }
        if (metadata == null)
        {
            throw new IllegalArgumentException("metadata must not be null for key " + key);
        }
        for (final Map.Entry<String, String> e : metadata.entrySet())
        {
            final String k = e.getKey();
            final String v = e.getValue();
            if (k == null || !META_KEY.matcher(k).matches() || k.equals(ObjectStore.CONTENT_SHA256))
            {
                throw new IllegalArgumentException("bad metadata key '" + k + "' for key " + key);
            }
            if (v == null || v.indexOf('\r') >= 0 || v.indexOf('\n') >= 0)
            {
                throw new IllegalArgumentException("bad metadata value for '" + k + "' on key " + key);
            }
        }
    }

    /** Relative, '/'-separated, no empty/./.. segments, no reserved local-store suffixes. */
    static void checkKey(final String key)
    {
        if (key == null || key.isEmpty() || key.startsWith("/") || key.endsWith("/") || key.contains("//") ||
            key.contains("\\") || key.endsWith(FileObjectStore.META_SUFFIX) || key.contains(FileObjectStore.TMP_MARK))
        {
            throw new IllegalArgumentException("bad object key: " + key);
        }
        for (final String segment : key.split("/"))
        {
            if (segment.equals(".") || segment.equals(".."))
            {
                throw new IllegalArgumentException("bad object key: " + key);
            }
        }
    }
}

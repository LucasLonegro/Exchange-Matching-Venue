package io.lmb.objectstore;

import java.time.Duration;
import java.util.Locale;
import java.util.function.Function;

/**
 * The {@code lmb.s3.*} keys used by {@link S3ObjectStore}. Empty values count as unset.
 *
 * @param endpoint       {@code lmb.s3.endpoint}: null = the AWS endpoint of the region.
 * @param region         {@code lmb.s3.region}, default {@code eu-west-3}.
 * @param pathStyle      {@code lmb.s3.pathStyle}, default true when an endpoint is set (MinIO).
 * @param accessKey      {@code lmb.s3.accessKey} (env {@code LMB_S3_ACCESS_KEY}); null with secretKey = SDK default chain.
 * @param secretKey      {@code lmb.s3.secretKey} (env {@code LMB_S3_SECRET_KEY}).
 * @param partSizeBytes  {@code lmb.s3.partSizeMb} (MiB, default 64, min 5): single PUT up to it, multipart above.
 * @param lockMode       {@code lmb.s3.lockMode}: null, GOVERNANCE or COMPLIANCE.
 * @param lockDays       {@code lmb.s3.lockDays}: per-object retention in days (needs lockMode); 0 = bucket default.
 * @param connectTimeout {@code lmb.s3.connectTimeoutMs}, default 5000.
 * @param readTimeout    {@code lmb.s3.readTimeoutMs} (socket read), default 60000.
 * @param attemptTimeout {@code lmb.s3.attemptTimeoutSec} (one HTTP attempt, whole part included), default 900.
 * @param maxAttempts    {@code lmb.s3.maxAttempts} (SDK standard retries, first attempt included), default 4.
 */
public record S3Settings(
    String endpoint,
    String region,
    boolean pathStyle,
    String accessKey,
    String secretKey,
    long partSizeBytes,
    String lockMode,
    int lockDays,
    Duration connectTimeout,
    Duration readTimeout,
    Duration attemptTimeout,
    int maxAttempts)
{
    public static final long MIN_PART_SIZE = 5L << 20;

    public S3Settings
    {
        if (partSizeBytes < MIN_PART_SIZE)
        {
            throw new IllegalArgumentException("lmb.s3.partSizeMb must be at least 5 (S3 minimum part size)");
        }
        if (lockMode != null && !lockMode.equals("GOVERNANCE") && !lockMode.equals("COMPLIANCE"))
        {
            throw new IllegalArgumentException("lmb.s3.lockMode must be empty, GOVERNANCE or COMPLIANCE: " + lockMode);
        }
        if (lockDays < 0 || (lockDays > 0 && lockMode == null))
        {
            throw new IllegalArgumentException("lmb.s3.lockDays needs lmb.s3.lockMode and must be positive");
        }
        if ((accessKey == null) != (secretKey == null))
        {
            throw new IllegalArgumentException("set both lmb.s3.accessKey and lmb.s3.secretKey, or neither");
        }
        if (maxAttempts < 1)
        {
            throw new IllegalArgumentException("lmb.s3.maxAttempts must be at least 1");
        }
        if (connectTimeout == null || connectTimeout.compareTo(Duration.ZERO) <= 0 ||
            readTimeout == null || readTimeout.compareTo(Duration.ZERO) <= 0 ||
            attemptTimeout == null || attemptTimeout.compareTo(Duration.ZERO) <= 0)
        {
            throw new IllegalArgumentException("lmb.s3 timeouts must be positive");
        }
    }

    public static S3Settings from(final Function<String, String> config)
    {
        final String endpoint = value(config, "lmb.s3.endpoint");
        final String pathStyle = value(config, "lmb.s3.pathStyle");
        final String lockMode = value(config, "lmb.s3.lockMode");
        return new S3Settings(
            endpoint,
            orDefault(value(config, "lmb.s3.region"), "eu-west-3"),
            pathStyle == null ? endpoint != null : Boolean.parseBoolean(pathStyle),
            credential(config, "lmb.s3.accessKey", "lmb.s3.access-key"),
            credential(config, "lmb.s3.secretKey", "lmb.s3.secret-key"),
            number(config, "lmb.s3.partSizeMb", 64) << 20,
            lockMode == null ? null : lockMode.toUpperCase(Locale.ROOT),
            (int)number(config, "lmb.s3.lockDays", 0),
            Duration.ofMillis(number(config, "lmb.s3.connectTimeoutMs", 5_000)),
            Duration.ofMillis(number(config, "lmb.s3.readTimeoutMs", 60_000)),
            Duration.ofSeconds(number(config, "lmb.s3.attemptTimeoutSec", 900)),
            (int)number(config, "lmb.s3.maxAttempts", 4));
    }

    /** Never prints the secret key. */
    @Override
    public String toString()
    {
        return "S3Settings[endpoint=" + (endpoint == null ? "aws" : endpoint) + ", region=" + region +
            ", pathStyle=" + pathStyle + ", credentials=" + (accessKey == null ? "default-chain" : "static:" + accessKey) +
            ", partSizeBytes=" + partSizeBytes + ", lockMode=" + lockMode + ", lockDays=" + lockDays +
            ", connectTimeout=" + connectTimeout + ", readTimeout=" + readTimeout +
            ", attemptTimeout=" + attemptTimeout + ", maxAttempts=" + maxAttempts + "]";
    }

    static String value(final Function<String, String> config, final String key)
    {
        final String v = config.apply(key);
        return v == null || v.isBlank() ? null : v.trim();
    }

    /** The usual lookup maps lmb.s3.accessKey to LMB_S3_ACCESSKEY; lmb.s3.access-key maps to LMB_S3_ACCESS_KEY. */
    private static String credential(final Function<String, String> config, final String key, final String altKey)
    {
        final String v = value(config, key);
        return v != null ? v : value(config, altKey);
    }

    private static String orDefault(final String v, final String def)
    {
        return v == null ? def : v;
    }

    private static long number(final Function<String, String> config, final String key, final long def)
    {
        final String v = value(config, key);
        if (v == null)
        {
            return def;
        }
        try
        {
            return Long.parseLong(v);
        }
        catch (final NumberFormatException ex)
        {
            throw new IllegalArgumentException(key + " is not a number: " + v, ex);
        }
    }
}

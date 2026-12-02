package io.lmb.objectstore;

import java.time.Instant;
import java.util.Map;

/**
 * One stored object. {@link ObjectStore#head} fills every field; {@link ObjectStore#list} only fills
 * key, size and lastModified ({@code contentSha256} null, {@code metadata} empty: S3 listings carry no user metadata).
 *
 * @param key           object key inside the bucket.
 * @param size          stored size in bytes.
 * @param contentSha256 hex SHA-256 of the logical content ({@code content-sha256} metadata), or null if absent.
 * @param lastModified  when the object was committed.
 * @param metadata      user metadata other than {@code content-sha256} (lower-case keys).
 */
public record ObjectInfo(String key, long size, String contentSha256, Instant lastModified, Map<String, String> metadata)
{
    public ObjectInfo
    {
        metadata = Map.copyOf(metadata);
    }
}

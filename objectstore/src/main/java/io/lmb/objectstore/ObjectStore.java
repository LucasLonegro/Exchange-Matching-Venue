package io.lmb.objectstore;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Write-once object store over one bucket: S3 ({@link S3ObjectStore}) or a local directory ({@link FileObjectStore}).
 * Objects are never overwritten or deleted through this API. Every failure is an {@link IOException} whose message
 * names the bucket and key; callers retry with backoff and never crash on it. Implementations are thread-safe.
 */
public interface ObjectStore extends AutoCloseable
{
    /** User metadata key holding the hex SHA-256 of the logical (uncompressed) content. */
    String CONTENT_SHA256 = "content-sha256";

    /**
     * Uploads {@code file} under {@code key} unless the key exists. {@code contentSha256} is the hex SHA-256 of the
     * logical (uncompressed) content, stored as user metadata {@code content-sha256}. After an upload the stored
     * object is read back (HEAD: size and metadata) and any mismatch is an IOException.
     *
     * @param metadata extra user metadata; keys lower-case {@code [a-z0-9-]}, not {@code content-sha256}.
     */
    PutOutcome putIfAbsent(String key, Path file, String contentSha256, Map<String, String> metadata) throws IOException;

    /** The object under {@code key}, or empty if there is none. */
    Optional<ObjectInfo> head(String key) throws IOException;

    /** Every object whose key starts with {@code prefix} (all pages), sorted by key; sha and metadata not filled. */
    List<ObjectInfo> list(String prefix) throws IOException;

    /** Downloads {@code key} to {@code target} (a tmp file beside it, then an atomic move). Missing key: NoSuchFileException. */
    void get(String key, Path target) throws IOException;

    String bucket();

    @Override
    void close();
}

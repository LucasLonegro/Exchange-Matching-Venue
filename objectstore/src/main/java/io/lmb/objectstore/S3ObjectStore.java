package io.lmb.objectstore;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.core.sync.ResponseTransformer;
import software.amazon.awssdk.http.urlconnection.UrlConnectionHttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3ClientBuilder;
import software.amazon.awssdk.services.s3.model.ChecksumAlgorithm;
import software.amazon.awssdk.services.s3.model.ChecksumMode;
import software.amazon.awssdk.services.s3.model.CompletedPart;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.HeadObjectResponse;
import software.amazon.awssdk.services.s3.model.ObjectLockMode;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.services.s3.model.S3Object;
import software.amazon.awssdk.services.s3.model.UploadPartResponse;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.net.URI;
import java.nio.channels.Channels;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

/**
 * {@link ObjectStore} on S3 (AWS or MinIO) through the AWS SDK v2 sync client and the JDK url-connection HTTP client.
 * putIfAbsent: HEAD, then one PUT (size &lt;= part size) or a multipart upload (aborted on failure), both with
 * {@code If-None-Match: *}, the SDK's SHA-256 checksum, {@code content-sha256} user metadata and, when configured,
 * per-object Object Lock retention; then HEAD again to verify size, metadata and lock mode.
 */
public final class S3ObjectStore implements ObjectStore
{
    private static final Logger LOG = LoggerFactory.getLogger(S3ObjectStore.class);

    private final S3Settings settings;
    private final String bucket;
    private final S3Client client;

    public S3ObjectStore(final S3Settings settings, final String bucket)
    {
        ObjectStores.checkBucket(bucket);
        this.settings = settings;
        this.bucket = bucket;
        final AwsCredentialsProvider credentials = settings.accessKey() == null ?
            DefaultCredentialsProvider.builder().build() :
            StaticCredentialsProvider.create(AwsBasicCredentials.create(settings.accessKey(), settings.secretKey()));
        final S3ClientBuilder builder = S3Client.builder()
            .region(Region.of(settings.region()))
            .credentialsProvider(credentials)
            .forcePathStyle(settings.pathStyle())
            .httpClientBuilder(UrlConnectionHttpClient.builder()
                .connectionTimeout(settings.connectTimeout())
                .socketTimeout(settings.readTimeout()))
            .overrideConfiguration(o -> o
                .apiCallAttemptTimeout(settings.attemptTimeout())
                .retryStrategy(r -> r.maxAttempts(settings.maxAttempts())));
        if (settings.endpoint() != null)
        {
            builder.endpointOverride(URI.create(settings.endpoint()));
        }
        this.client = builder.build();
        LOG.info("S3 object store bucket={} {}", bucket, settings);
    }

    @Override
    public PutOutcome putIfAbsent(
        final String key, final Path file, final String contentSha256, final Map<String, String> metadata)
        throws IOException
    {
        ObjectStores.checkPut(key, contentSha256, metadata);
        final Optional<PutOutcome> existing = existing(key, contentSha256);
        if (existing.isPresent())
        {
            return existing.get();
        }
        final long size;
        try
        {
            size = Files.size(file);
        }
        catch (final IOException ex)
        {
            throw error("put", key, ex);
        }
        final Map<String, String> userMeta = new HashMap<>(metadata);
        userMeta.put(CONTENT_SHA256, contentSha256);
        final Instant retainUntil = settings.lockDays() > 0 ?
            Instant.now().plus(Duration.ofDays(settings.lockDays())) : null;
        final long start = System.nanoTime();
        final int parts;
        try
        {
            parts = size <= settings.partSizeBytes() ?
                putSingle(key, file, size, userMeta, retainUntil) : putMultipart(key, file, size, userMeta, retainUntil);
        }
        catch (final S3Exception ex)
        {
            if (ex.statusCode() == 412 || ex.statusCode() == 409)
            {
                // If-None-Match: * lost a race with another writer of the same key
                final Optional<PutOutcome> raced = existing(key, contentSha256);
                if (raced.isPresent())
                {
                    return raced.get();
                }
            }
            throw error("put", key, ex);
        }
        catch (final SdkException | UncheckedIOException ex)
        {
            throw error("put", key, ex);
        }
        verify(key, size, contentSha256, metadata);
        LOG.info("uploaded s3://{}/{} size={} parts={} in {} ms", bucket, key, size, parts,
            (System.nanoTime() - start) / 1_000_000);
        return PutOutcome.UPLOADED;
    }

    @Override
    public Optional<ObjectInfo> head(final String key) throws IOException
    {
        ObjectStores.checkKey(key);
        return headRaw(key).map(h ->
        {
            final Map<String, String> userMeta = new HashMap<>(h.metadata());
            final String sha = userMeta.remove(CONTENT_SHA256);
            return new ObjectInfo(key, h.contentLength(), sha, h.lastModified(), userMeta);
        });
    }

    @Override
    public List<ObjectInfo> list(final String prefix) throws IOException
    {
        final List<ObjectInfo> out = new ArrayList<>();
        try
        {
            for (final S3Object o : client.listObjectsV2Paginator(b -> b.bucket(bucket).prefix(prefix)).contents())
            {
                out.add(new ObjectInfo(o.key(), o.size(), null, o.lastModified(), Map.of()));
            }
        }
        catch (final SdkException ex)
        {
            throw error("list", prefix + "*", ex);
        }
        out.sort(Comparator.comparing(ObjectInfo::key));
        return out;
    }

    @Override
    public void get(final String key, final Path target) throws IOException
    {
        ObjectStores.checkKey(key);
        final Path abs = target.toAbsolutePath();
        final Path tmp = abs.resolveSibling(abs.getFileName() + FileObjectStore.TMP_MARK + UUID.randomUUID());
        try
        {
            final GetObjectResponse r = client.getObject(
                b -> b.bucket(bucket).key(key).checksumMode(ChecksumMode.ENABLED), ResponseTransformer.toFile(tmp));
            final long actual = Files.size(tmp);
            if (r.contentLength() == null || actual != r.contentLength())
            {
                throw new IOException("get s3://" + bucket + "/" + key + " failed: read " + actual +
                    " bytes, expected " + r.contentLength());
            }
            try (FileChannel ch = FileChannel.open(tmp, StandardOpenOption.WRITE))
            {
                ch.force(true);
            }
            Files.move(tmp, abs, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        }
        catch (final S3Exception ex)
        {
            if (ex.statusCode() == 404)
            {
                throw new NoSuchFileException("s3://" + bucket + "/" + key);
            }
            throw error("get", key, ex);
        }
        catch (final SdkException | UncheckedIOException ex)
        {
            throw error("get", key, ex);
        }
        catch (final IOException ex)
        {
            throw ex.getMessage() != null && ex.getMessage().contains("s3://" + bucket + "/" + key) ? ex :
                error("get", key, ex);
        }
        finally
        {
            try
            {
                Files.deleteIfExists(tmp);
            }
            catch (final IOException ignored)
            {
                // never mask an in-flight exception
            }
        }
    }

    @Override
    public String bucket()
    {
        return bucket;
    }

    @Override
    public void close()
    {
        client.close();
    }

    /** For tests: the underlying client (bucket setup, retention checks). */
    S3Client client()
    {
        return client;
    }

    private Optional<PutOutcome> existing(final String key, final String contentSha256) throws IOException
    {
        return headRaw(key).map(h ->
            contentSha256.equals(h.metadata().get(CONTENT_SHA256)) ? PutOutcome.ALREADY_PRESENT : PutOutcome.CONFLICT);
    }

    private Optional<HeadObjectResponse> headRaw(final String key) throws IOException
    {
        try
        {
            return Optional.of(client.headObject(b -> b.bucket(bucket).key(key)));
        }
        catch (final S3Exception ex)
        {
            if (ex.statusCode() == 404)
            {
                return Optional.empty();
            }
            throw error("head", key, ex);
        }
        catch (final SdkException ex)
        {
            throw error("head", key, ex);
        }
    }

    private int putSingle(
        final String key, final Path file, final long size, final Map<String, String> userMeta, final Instant retainUntil)
    {
        final PutObjectRequest.Builder req = PutObjectRequest.builder()
            .bucket(bucket).key(key).contentLength(size).metadata(userMeta)
            .checksumAlgorithm(ChecksumAlgorithm.SHA256)
            .ifNoneMatch("*");
        if (retainUntil != null)
        {
            req.objectLockMode(settings.lockMode()).objectLockRetainUntilDate(retainUntil);
        }
        client.putObject(req.build(), RequestBody.fromFile(file));
        return 1;
    }

    private int putMultipart(
        final String key, final Path file, final long size, final Map<String, String> userMeta, final Instant retainUntil)
    {
        final String uploadId = client.createMultipartUpload(b ->
        {
            b.bucket(bucket).key(key).metadata(userMeta).checksumAlgorithm(ChecksumAlgorithm.SHA256);
            if (retainUntil != null)
            {
                b.objectLockMode(settings.lockMode()).objectLockRetainUntilDate(retainUntil);
            }
        }).uploadId();
        try
        {
            final List<CompletedPart> parts = new ArrayList<>();
            for (long offset = 0; offset < size; offset += settings.partSizeBytes())
            {
                final int partNumber = parts.size() + 1;
                final long from = offset;
                final long len = Math.min(settings.partSizeBytes(), size - offset);
                final RequestBody body = RequestBody.fromContentProvider(
                    () -> openRange(file, from, len), len, "application/octet-stream");
                final UploadPartResponse r = client.uploadPart(b -> b.bucket(bucket).key(key).uploadId(uploadId)
                    .partNumber(partNumber).contentLength(len).checksumAlgorithm(ChecksumAlgorithm.SHA256), body);
                parts.add(CompletedPart.builder().partNumber(partNumber).eTag(r.eTag())
                    .checksumSHA256(r.checksumSHA256()).build());
            }
            client.completeMultipartUpload(b -> b.bucket(bucket).key(key).uploadId(uploadId).ifNoneMatch("*")
                .multipartUpload(m -> m.parts(parts)));
            return parts.size();
        }
        catch (final RuntimeException ex)
        {
            try
            {
                client.abortMultipartUpload(b -> b.bucket(bucket).key(key).uploadId(uploadId));
                LOG.warn("aborted multipart upload s3://{}/{} after {}", bucket, key, ex.toString());
            }
            catch (final RuntimeException abortEx)
            {
                ex.addSuppressed(abortEx);
                LOG.warn("could not abort multipart upload s3://{}/{} id={}: {}", bucket, key, uploadId, abortEx.toString());
            }
            throw ex;
        }
    }

    private static InputStream openRange(final Path file, final long offset, final long len)
    {
        try
        {
            final FileChannel ch = FileChannel.open(file, StandardOpenOption.READ);
            ch.position(offset);
            final InputStream in = Channels.newInputStream(ch);
            return new InputStream()
            {
                private long left = len;

                @Override
                public int read() throws IOException
                {
                    if (left <= 0)
                    {
                        return -1;
                    }
                    final int b = in.read();
                    if (b >= 0)
                    {
                        left--;
                    }
                    return b;
                }

                @Override
                public int read(final byte[] buf, final int off, final int n) throws IOException
                {
                    if (left <= 0)
                    {
                        return -1;
                    }
                    final int r = in.read(buf, off, (int)Math.min(n, left));
                    if (r > 0)
                    {
                        left -= r;
                    }
                    return r;
                }

                @Override
                public void close() throws IOException
                {
                    in.close();
                }
            };
        }
        catch (final IOException ex)
        {
            throw new UncheckedIOException(ex);
        }
    }

    private void verify(final String key, final long size, final String contentSha256, final Map<String, String> metadata)
        throws IOException
    {
        final HeadObjectResponse h = headRaw(key).orElseThrow(
            () -> new IOException("put s3://" + bucket + "/" + key + " failed: not visible after upload"));
        final Map<String, String> stored = new HashMap<>(h.metadata());
        final String sha = stored.remove(CONTENT_SHA256);
        String why = null;
        if (h.contentLength() != size)
        {
            why = "size " + h.contentLength() + ", expected " + size;
        }
        else if (!contentSha256.equals(sha) || !stored.equals(metadata))
        {
            why = "metadata " + h.metadata() + " differs";
        }
        else if (settings.lockMode() != null && h.objectLockMode() != ObjectLockMode.fromValue(settings.lockMode()))
        {
            why = "object lock mode " + h.objectLockModeAsString() + ", expected " + settings.lockMode();
        }
        if (why != null)
        {
            throw new IOException("put s3://" + bucket + "/" + key + " failed verification: " + why);
        }
    }

    private IOException error(final String op, final String key, final Exception ex)
    {
        String why = ex.getMessage();
        if (ex instanceof S3Exception s3)
        {
            final String code = s3.awsErrorDetails() == null ? null : s3.awsErrorDetails().errorCode();
            why = "HTTP " + s3.statusCode() + " " + code + ": " + s3.getMessage();
            if (s3.statusCode() == 403)
            {
                why = "access denied (check lmb.s3.accessKey/secretKey and the bucket policy), " + why;
            }
        }
        return new IOException(op + " s3://" + bucket + "/" + key + " failed: " + why, ex);
    }
}

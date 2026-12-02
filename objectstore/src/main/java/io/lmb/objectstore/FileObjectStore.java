package io.lmb.objectstore;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.StringReader;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;

/**
 * {@link ObjectStore} on a directory: object {@code <localDir>/<bucket>/<key>} plus a {@code <key>.meta} sidecar
 * (sha, size, commit time, user metadata). Data and sidecar are written to {@code *.tmp-<uuid>}, fsynced and moved
 * atomically; the sidecar is written last and is the commit marker, so a torn write (tmp files, data without a
 * sidecar) is invisible and the next put overwrites it. Puts are serialised per store, across processes too
 * ({@code <localDir>/.<bucket>.lock}). For the lite local profile and unit tests.
 */
public final class FileObjectStore implements ObjectStore
{
    static final String META_SUFFIX = ".meta";
    static final String TMP_MARK = ".tmp-";
    private static final String META_PREFIX = "meta.";
    /** JVM-wide locks per canonical lockFile so two instances in one JVM never trigger OverlappingFileLockException. */
    private static final ConcurrentHashMap<Path, ReentrantLock> LOCKS = new ConcurrentHashMap<>();

    private final Path root;
    private final Path lockFile;
    private final String bucket;
    private final ReentrantLock lock;

    public FileObjectStore(final Path localDir, final String bucket) throws IOException
    {
        ObjectStores.checkBucket(bucket);
        this.bucket = bucket;
        this.root = localDir.resolve(bucket);
        this.lockFile = localDir.resolve("." + bucket + ".lock").toAbsolutePath().normalize();
        this.lock = LOCKS.computeIfAbsent(this.lockFile, k -> new ReentrantLock());
        Files.createDirectories(root);
    }

    @Override
    public PutOutcome putIfAbsent(
        final String key, final Path file, final String contentSha256, final Map<String, String> metadata)
        throws IOException
    {
        ObjectStores.checkPut(key, contentSha256, metadata);
        lock.lock();
        try (FileChannel ch = FileChannel.open(lockFile, StandardOpenOption.CREATE, StandardOpenOption.WRITE);
            FileLock ignored = ch.lock())
        {
            final Optional<ObjectInfo> existing = head(key);
            if (existing.isPresent())
            {
                return contentSha256.equals(existing.get().contentSha256()) ?
                    PutOutcome.ALREADY_PRESENT : PutOutcome.CONFLICT;
            }
            final Path data = path(key);
            Files.createDirectories(data.getParent());
            final long size;
            try (InputStream in = Files.newInputStream(file))
            {
                size = writeAtomically(data, out -> in.transferTo(out));
            }
            final Properties p = new Properties();
            p.setProperty(CONTENT_SHA256, contentSha256);
            p.setProperty("size", Long.toString(size));
            p.setProperty("lastModified", Instant.now().toString());
            metadata.forEach((k, v) -> p.setProperty(META_PREFIX + k, v));
            final ByteArrayOutputStream buf = new ByteArrayOutputStream();
            p.store(buf, null);
            writeAtomically(meta(key), out ->
            {
                buf.writeTo(out);
                return buf.size();
            });
            fsync(data.getParent());

            final ObjectInfo stored = head(key).orElseThrow(() -> error("put", key, "not visible after write", null));
            if (stored.size() != Files.size(file) || !contentSha256.equals(stored.contentSha256()) ||
                !stored.metadata().equals(metadata))
            {
                throw error("put", key, "stored object differs: " + stored, null);
            }
            return PutOutcome.UPLOADED;
        }
        catch (final IOException ex)
        {
            throw ex.getMessage() != null && ex.getMessage().contains(bucket + "/" + key) ? ex : error("put", key, ex.toString(), ex);
        }
        finally
        {
            lock.unlock();
        }
    }

    @Override
    public Optional<ObjectInfo> head(final String key) throws IOException
    {
        ObjectStores.checkKey(key);
        final Path meta = meta(key);
        if (!Files.isRegularFile(meta))
        {
            return Optional.empty();
        }
        try
        {
            final Properties p = new Properties();
            p.load(new StringReader(Files.readString(meta, StandardCharsets.ISO_8859_1)));
            final Map<String, String> userMeta = new HashMap<>();
            for (final String name : p.stringPropertyNames())
            {
                if (name.startsWith(META_PREFIX))
                {
                    userMeta.put(name.substring(META_PREFIX.length()), p.getProperty(name));
                }
            }
            if (!Files.isRegularFile(path(key)))
            {
                throw error("head", key, "sidecar without data", null);
            }
            return Optional.of(new ObjectInfo(key, Long.parseLong(p.getProperty("size")), p.getProperty(CONTENT_SHA256),
                Instant.parse(p.getProperty("lastModified")), userMeta));
        }
        catch (final NoSuchFileException ex)
        {
            return Optional.empty();
        }
        catch (final IOException ex)
        {
            throw ex.getMessage() != null && ex.getMessage().contains(bucket + "/" + key) ? ex :
                error("head", key, ex.toString(), ex);
        }
        catch (final RuntimeException ex)
        {
            throw error("head", key, "bad sidecar: " + ex, ex);
        }
    }

    @Override
    public List<ObjectInfo> list(final String prefix) throws IOException
    {
        final List<ObjectInfo> out = new ArrayList<>();
        try
        {
            Files.walkFileTree(root, new SimpleFileVisitor<>()
            {
                @Override
                public FileVisitResult visitFile(final Path f, final BasicFileAttributes attrs) throws IOException
                {
                    if (attrs.isRegularFile())
                    {
                        final String rel = root.relativize(f).toString().replace(f.getFileSystem().getSeparator(), "/");
                        if (rel.endsWith(META_SUFFIX) && !rel.contains(TMP_MARK))
                        {
                            final String key = rel.substring(0, rel.length() - META_SUFFIX.length());
                            if (key.startsWith(prefix))
                            {
                                head(key).ifPresent(
                                    i -> out.add(new ObjectInfo(i.key(), i.size(), null, i.lastModified(), Map.of())));
                            }
                        }
                    }
                    return FileVisitResult.CONTINUE;
                }

                @Override
                public FileVisitResult visitFileFailed(final Path f, final IOException exc) throws IOException
                {
                    if (exc instanceof NoSuchFileException)
                    {
                        return FileVisitResult.CONTINUE; // concurrent tmp rename/delete
                    }
                    throw exc;
                }
            });
        }
        catch (final IOException ex)
        {
            throw error("list", prefix + "*", ex.toString(), ex);
        }
        out.sort(Comparator.comparing(ObjectInfo::key));
        return out;
    }

    @Override
    public void get(final String key, final Path target) throws IOException
    {
        final ObjectInfo info = head(key).orElseThrow(() -> new NoSuchFileException(bucket + "/" + key));
        final Path abs = target.toAbsolutePath();
        final Path tmp = abs.resolveSibling(abs.getFileName() + TMP_MARK + UUID.randomUUID());
        try
        {
            final long n;
            try (InputStream in = Files.newInputStream(path(key));
                FileChannel ch = FileChannel.open(tmp, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);
                java.io.OutputStream out = java.nio.channels.Channels.newOutputStream(ch))
            {
                n = in.transferTo(out);
                out.flush();
                ch.force(true);
            }
            if (n != info.size())
            {
                throw error("get", key, "read " + n + " bytes, expected " + info.size(), null);
            }
            Files.move(tmp, abs, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        }
        catch (final IOException ex)
        {
            throw ex.getMessage() != null && ex.getMessage().contains(bucket + "/" + key) ? ex :
                error("get", key, ex.toString(), ex);
        }
        finally
        {
            deleteQuietly(tmp);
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
    }

    Path root()
    {
        return root;
    }

    private Path path(final String key)
    {
        return root.resolve(key);
    }

    private Path meta(final String key)
    {
        return root.resolve(key + META_SUFFIX);
    }

    private IOException error(final String op, final String key, final String why, final Throwable cause)
    {
        return new IOException(op + " " + bucket + "/" + key + " (local " + root + ") failed: " + why, cause);
    }

    private interface Writer
    {
        long write(java.io.OutputStream out) throws IOException;
    }

    /** tmp beside target, fsync, atomic move (replacing). Returns the bytes written. */
    private static long writeAtomically(final Path target, final Writer writer) throws IOException
    {
        final Path tmp = target.resolveSibling(target.getFileName() + TMP_MARK + UUID.randomUUID());
        try
        {
            final long n;
            try (FileChannel ch = FileChannel.open(tmp, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);
                java.io.OutputStream out = java.nio.channels.Channels.newOutputStream(ch))
            {
                n = writer.write(out);
                out.flush();
                ch.force(true);
            }
            Files.move(tmp, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            return n;
        }
        finally
        {
            deleteQuietly(tmp);
        }
    }

    private static void deleteQuietly(final Path p)
    {
        try
        {
            Files.deleteIfExists(p);
        }
        catch (final IOException ignored)
        {
            // never mask an in-flight exception
        }
    }

    private static void fsync(final Path dir)
    {
        try (FileChannel ch = FileChannel.open(dir, StandardOpenOption.READ))
        {
            ch.force(true);
        }
        catch (final IOException ignored)
        {
            // directory fsync is not supported everywhere; the data and sidecar themselves are synced
        }
    }
}

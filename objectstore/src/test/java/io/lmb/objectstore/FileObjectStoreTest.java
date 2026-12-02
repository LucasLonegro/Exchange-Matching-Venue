package io.lmb.objectstore;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class FileObjectStoreTest
{
    @TempDir
    Path dir;

    private Path file(final String name, final String content) throws IOException
    {
        return Files.writeString(dir.resolve(name), content);
    }

    private ObjectStore store() throws IOException
    {
        return ObjectStores.open(k -> k.equals("lmb.s3.localDir") ? dir.resolve("store").toString() : null, "lmb-worm");
    }

    @Test
    void putHeadGetRoundTrip() throws IOException
    {
        final Path src = file("a.bin", "hello day");
        final String sha = ObjectStores.sha256(src);
        try (ObjectStore store = store())
        {
            assertTrue(store instanceof FileObjectStore);
            assertEquals("lmb-worm", store.bucket());
            assertTrue(store.head("events/shard-0/2026-12-01.bin").isEmpty());
            assertEquals(PutOutcome.UPLOADED,
                store.putIfAbsent("events/shard-0/2026-12-01.bin", src, sha, Map.of("trading-date", "2026-12-01")));

            final ObjectInfo info = store.head("events/shard-0/2026-12-01.bin").orElseThrow();
            assertEquals(9, info.size());
            assertEquals(sha, info.contentSha256());
            assertEquals(Map.of("trading-date", "2026-12-01"), info.metadata());
            assertTrue(Files.isRegularFile(dir.resolve("store/lmb-worm/events/shard-0/2026-12-01.bin")));
            assertTrue(Files.isRegularFile(dir.resolve("store/lmb-worm/events/shard-0/2026-12-01.bin.meta")));

            final Path target = dir.resolve("out/copy.bin");
            Files.createDirectories(target.getParent());
            store.get("events/shard-0/2026-12-01.bin", target);
            assertArrayEquals(Files.readAllBytes(src), Files.readAllBytes(target));
            assertEquals(sha, ObjectStores.sha256(target));
            try (var files = Files.list(target.getParent()))
            {
                assertEquals(1, files.count(), "no tmp file left beside the target");
            }
            assertThrows(NoSuchFileException.class, () -> store.get("events/missing", target));
        }
    }

    @Test
    void alreadyPresentAndConflictWriteNothing() throws IOException
    {
        final Path src = file("a.bin", "v1");
        final Path other = file("b.bin", "v2-longer");
        try (ObjectStore store = store())
        {
            final String sha = ObjectStores.sha256(src);
            assertEquals(PutOutcome.UPLOADED, store.putIfAbsent("k", src, sha, Map.of()));
            assertEquals(PutOutcome.ALREADY_PRESENT, store.putIfAbsent("k", other, sha, Map.of()));
            assertEquals(PutOutcome.CONFLICT, store.putIfAbsent("k", other, ObjectStores.sha256(other), Map.of()));
            assertEquals(2, store.head("k").orElseThrow().size(), "original kept");
        }
    }

    @Test
    void listFiltersByPrefixSortedWithoutMetadata() throws IOException
    {
        final Path src = file("a.bin", "x");
        final String sha = ObjectStores.sha256(src);
        try (ObjectStore store = store())
        {
            for (final String key : List.of("events/s1/d2", "events/s0/d1", "raft/m0/r1", "events/s0/d0"))
            {
                store.putIfAbsent(key, src, sha, Map.of("a", "b"));
            }
            final List<ObjectInfo> events = store.list("events/s0/");
            assertEquals(List.of("events/s0/d0", "events/s0/d1"), events.stream().map(ObjectInfo::key).toList());
            assertNull(events.get(0).contentSha256());
            assertTrue(events.get(0).metadata().isEmpty());
            assertEquals(1, events.get(0).size());
            assertEquals(4, store.list("").size());
            assertTrue(store.list("nothing/").isEmpty());
        }
    }

    @Test
    void tornWritesAreInvisibleAndOverwritten() throws IOException
    {
        final Path src = file("a.bin", "complete");
        final String sha = ObjectStores.sha256(src);
        try (ObjectStore store = store())
        {
            final Path root = dir.resolve("store/lmb-worm/d");
            Files.createDirectories(root);
            Files.writeString(root.resolve("x.tmp-123"), "torn");
            Files.writeString(root.resolve("y.meta.tmp-456"), "torn");
            Files.writeString(root.resolve("y"), "data without sidecar");
            assertTrue(store.list("").isEmpty());
            assertTrue(store.head("d/y").isEmpty());
            assertEquals(PutOutcome.UPLOADED, store.putIfAbsent("d/y", src, sha, Map.of()));
            assertEquals("complete", Files.readString(root.resolve("y")));
            assertEquals(List.of("d/y"), store.list("d/").stream().map(ObjectInfo::key).toList());
        }
    }

    @Test
    void concurrentPutsOfOneKeyUploadOnce() throws Exception
    {
        final Path src = file("a.bin", "same");
        final String sha = ObjectStores.sha256(src);
        final ExecutorService pool = Executors.newFixedThreadPool(4);
        try (ObjectStore store = store())
        {
            final List<Future<PutOutcome>> results = pool.invokeAll(
                List.of(() -> store.putIfAbsent("k", src, sha, Map.of()), () -> store.putIfAbsent("k", src, sha, Map.of()),
                    () -> store.putIfAbsent("k", src, sha, Map.of()), () -> store.putIfAbsent("k", src, sha, Map.of())));
            int uploaded = 0;
            for (final Future<PutOutcome> r : results)
            {
                uploaded += r.get() == PutOutcome.UPLOADED ? 1 : 0;
            }
            assertEquals(1, uploaded);
        }
        finally
        {
            pool.shutdownNow();
        }
    }

    @Test
    void rejectsBadKeysShaAndMetadata() throws IOException
    {
        final Path src = file("a.bin", "x");
        final String sha = ObjectStores.sha256(src);
        try (ObjectStore store = store())
        {
            for (final String key : List.of("", "/abs", "a/../b", "a//b", "dir/", "x.meta", "x.tmp-1"))
            {
                assertThrows(IllegalArgumentException.class, () -> store.putIfAbsent(key, src, sha, Map.of()), key);
            }
            assertThrows(IllegalArgumentException.class, () -> store.putIfAbsent("k", src, "ABC", Map.of()));
            assertThrows(IllegalArgumentException.class, () -> store.putIfAbsent("k", src, sha, Map.of("Upper", "v")));
            assertThrows(IllegalArgumentException.class,
                () -> store.putIfAbsent("k", src, sha, Map.of(ObjectStore.CONTENT_SHA256, sha)));
            assertFalse(store.head("k").isPresent());
        }
    }

    @Test
    void missingSourceFileIsIOExceptionNamingTheKey() throws IOException
    {
        try (ObjectStore store = store())
        {
            final IOException ex = assertThrows(IOException.class,
                () -> store.putIfAbsent("k/1", dir.resolve("nope"), "0".repeat(64), Map.of()));
            assertTrue(ex.getMessage().contains("lmb-worm/k/1"), ex.getMessage());
            assertTrue(store.head("k/1").isEmpty());
        }
    }

    @Test
    void rejectsBadBucketNames()
    {
        for (final String b : List.of("", ".", "..", "a/b", ".hidden"))
        {
            assertThrows(IllegalArgumentException.class, () -> new FileObjectStore(dir.resolve("store"), b), b);
        }
    }

    @Test
    void getSizeMismatchPreservesExistingTarget() throws IOException
    {
        final Path src = file("a.bin", "hello");
        final String sha = ObjectStores.sha256(src);
        try (ObjectStore store = store())
        {
            store.putIfAbsent("k", src, sha, Map.of());
            // corrupt the stored file size on disk without changing the sidecar
            Files.writeString(dir.resolve("store/lmb-worm/k"), "hi");
            final Path target = dir.resolve("existing.bin");
            Files.writeString(target, "keep me");
            assertThrows(IOException.class, () -> store.get("k", target));
            assertEquals("keep me", Files.readString(target), "target must stay intact on size mismatch");
        }
    }

    @Test
    void twoInstancesInSameJvmSerializePutsCleanly() throws Exception
    {
        final Path src = file("a.bin", "same");
        final String sha = ObjectStores.sha256(src);
        final ExecutorService pool = Executors.newFixedThreadPool(2);
        try (ObjectStore s1 = store(); ObjectStore s2 = store())
        {
            final List<Future<PutOutcome>> results = pool.invokeAll(List.of(
                () -> s1.putIfAbsent("k", src, sha, Map.of()),
                () -> s2.putIfAbsent("k", src, sha, Map.of())));
            int uploaded = 0;
            for (final Future<PutOutcome> r : results)
            {
                uploaded += r.get() == PutOutcome.UPLOADED ? 1 : 0;
            }
            assertEquals(1, uploaded);
        }
        finally
        {
            pool.shutdownNow();
        }
    }
}

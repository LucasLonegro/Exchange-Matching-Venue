package io.lmb.objectstore;

/** Result of {@link ObjectStore#putIfAbsent}. */
public enum PutOutcome
{
    /** The object was written and verified (size and metadata read back). */
    UPLOADED,
    /** The key already holds an object with the same {@code content-sha256}; nothing written. */
    ALREADY_PRESENT,
    /** The key already holds an object with a different or missing {@code content-sha256}; nothing written. */
    CONFLICT
}

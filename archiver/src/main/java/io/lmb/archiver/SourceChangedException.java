package io.lmb.archiver;

/** The member's files changed underneath (purge or roll in progress) or are inconsistent: re-read next round. */
public final class SourceChangedException extends Exception
{
    public SourceChangedException(final String message)
    {
        super(message);
    }

    public SourceChangedException(final String message, final Throwable cause)
    {
        super(message, cause);
    }
}

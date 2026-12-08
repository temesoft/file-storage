package com.temesoft.fs;

import java.io.IOException;

/**
 * Checks shared by the storage implementations: generated paths must stay inside the storage root, range reads must be
 * valid, and {@link FileStorageService#deleteAll()} must be allowed explicitly.
 *
 * @since 1.14.0
 */
final class FileStorageSupport {

    static final String DELETE_ALL_DISABLED = "deleteAll() is disabled for this storage: enable it with the "
            + "allowDeleteAll constructor argument or the 'allow-delete-all' property";

    private FileStorageSupport() {
    }

    /**
     * Throws when {@link FileStorageService#deleteAll()} is not allowed for a storage instance.
     */
    static void checkDeleteAllAllowed(final boolean allowDeleteAll) {
        if (!allowDeleteAll) {
            throw new FileStorageException(DELETE_ALL_DISABLED);
        }
    }

    /**
     * Returns the generated path when it is a plain relative path: not empty, not absolute, and without empty,
     * {@code .} or {@code ..} segments. This keeps every file inside the storage root.
     */
    static String checkRelativePath(final String path) {
        if (path == null || path.isEmpty() || path.startsWith(FileStorageId.SEPARATOR) || path.startsWith("\\")) {
            throw new FileStorageException("Generated path must be a relative path: " + path);
        }
        for (final String segment : path.split("[/\\\\]", -1)) {
            if (segment.isEmpty() || ".".equals(segment) || "..".equals(segment)) {
                throw new FileStorageException("Generated path must not contain empty, '.' or '..' segments: " + path);
            }
        }
        return path;
    }

    /**
     * Throws when a range is invalid: negative start, or end before start.
     */
    static void checkRange(final Object id, final long startPosition, final long endPosition) {
        if (startPosition < 0 || endPosition < startPosition) {
            throw new FileStorageException("Invalid range [" + startPosition + ", " + endPosition
                    + ") for file with ID: " + id);
        }
    }

    /**
     * Returns the range end clamped to the file size. Throws when the range starts at or past the end of the file.
     */
    static long clampRangeEnd(final long startPosition, final long endPosition, final long size) throws IOException {
        if (startPosition >= size) {
            throw new IOException("Range start " + startPosition + " is at or past the end of the file (size " + size + ")");
        }
        return Math.min(endPosition, size);
    }
}

package com.temesoft.fs;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.Arrays;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.apache.commons.lang3.RandomStringUtils.secure;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Assertions for the behaviour every {@link FileStorageService} implementation shares: range reads, stream closing
 * and the {@link FileStorageService#deleteAll()} guard.
 */
final class FileStorageContract {

    static final int CONTENT_SIZE = 1024;

    private FileStorageContract() {
    }

    static byte[] randomContent() {
        return secure().nextAlphanumeric(CONTENT_SIZE).getBytes(UTF_8);
    }

    /**
     * Checks that a range past the end is clamped, an empty range returns no bytes, a range starting at or past
     * the end fails, and a negative or reversed range is rejected.
     */
    static <T> void assertRangeContract(final FileStorageService<T> service, final T id) {
        final var content = randomContent();
        service.create(id, content);
        try {
            assertThat(service.getBytes(id, 1000, 5000)).isEqualTo(Arrays.copyOfRange(content, 1000, CONTENT_SIZE));
            assertThat(service.getBytes(id, 0, CONTENT_SIZE)).isEqualTo(content);
            assertThat(service.getBytes(id, CONTENT_SIZE - 1, Long.MAX_VALUE))
                    .isEqualTo(Arrays.copyOfRange(content, CONTENT_SIZE - 1, CONTENT_SIZE));
            assertThat(service.getBytes(id, 7, 7)).isEmpty();
            assertThatThrownBy(() -> service.getBytes(id, CONTENT_SIZE, CONTENT_SIZE + 10))
                    .isInstanceOf(FileStorageException.class)
                    .hasMessage("Unable to get bytes range from file with ID: %s", id)
                    .hasRootCauseMessage("Range start %d is at or past the end of the file (size %d)",
                            CONTENT_SIZE, CONTENT_SIZE);
            assertThatThrownBy(() -> service.getBytes(id, -1, 10))
                    .isInstanceOf(FileStorageException.class)
                    .hasMessage("Invalid range [-1, 10) for file with ID: %s", id);
            assertThatThrownBy(() -> service.getBytes(id, 10, 4))
                    .isInstanceOf(FileStorageException.class)
                    .hasMessage("Invalid range [10, 4) for file with ID: %s", id);
        } finally {
            service.delete(id);
        }
    }

    /**
     * Checks that create(id, inputStream, size) closes the stream when it succeeds and when it fails.
     */
    static <T> void assertCreateClosesStream(final FileStorageService<T> service, final T id) {
        final var content = randomContent();
        final var stored = new TrackingInputStream(content);
        service.create(id, stored, content.length);
        try {
            assertThat(stored.isClosed()).isTrue();
            final var rejected = new TrackingInputStream(content);
            assertThatThrownBy(() -> service.create(id, rejected, content.length))
                    .isInstanceOf(FileStorageException.class)
                    .hasMessage("Unable to create file with ID: %s", id);
            assertThat(rejected.isClosed()).isTrue();
        } finally {
            service.delete(id);
        }
    }

    /**
     * Checks that deleteAll() removes the files but keeps the storage usable: the root directory, bucket or
     * container is still there and new files can be created in it.
     */
    static <T> void assertDeleteAllKeepsStorage(final FileStorageService<T> service, final T id, final T otherId) {
        final var content = randomContent();
        service.create(id, content);
        service.create(otherId, content);
        service.deleteAll();
        assertThat(service.exists(id)).isFalse();
        assertThat(service.exists(otherId)).isFalse();
        service.create(id, content);
        assertThat(service.getBytes(id)).isEqualTo(content);
        service.delete(id);
    }

    /**
     * Checks that deleteAll() fails when it was not allowed for the storage instance.
     */
    static void assertDeleteAllDisabled(final FileStorageService<?> service) {
        assertThatThrownBy(service::deleteAll)
                .isInstanceOf(FileStorageException.class)
                .hasMessage(FileStorageSupport.DELETE_ALL_DISABLED);
    }

    /**
     * Id service whose generated path is the id itself, used to feed unsafe paths to a storage.
     */
    static FileStorageIdService<String> literalPathIdService() {
        return value -> new FileStorageId<>(value) {
            @Override
            public String generatePath() {
                return value;
            }
        };
    }

    /**
     * Checks that a storage refuses generated paths that are absolute or contain empty, '.' or '..' segments.
     */
    static void assertRejectsUnsafePaths(final FileStorageService<String> service) {
        for (final var path : new String[]{"../escape", "a/../../escape", "/absolute/file", "a//b", "a/./b", ""}) {
            assertThatThrownBy(() -> service.create(path, randomContent()))
                    .isInstanceOf(FileStorageException.class)
                    .hasStackTraceContaining("Generated path must");
        }
    }

    /**
     * Checks that a create(id, inputStream, size) whose stream fails part way leaves no partial file behind.
     */
    static <T> void assertFailedStreamLeavesNoFile(final FileStorageService<T> service, final T id) {
        final var failing = new InputStream() {
            private int remaining = 100;

            @Override
            public int read() throws IOException {
                if (remaining-- > 0) {
                    return 'x';
                }
                throw new IOException("Stream failed");
            }

            @Override
            public int read(final byte[] buffer, final int offset, final int length) throws IOException {
                if (length == 0) {
                    return 0;
                }
                buffer[offset] = (byte) read();
                return 1;
            }
        };
        assertThatThrownBy(() -> service.create(id, failing, CONTENT_SIZE))
                .isInstanceOf(FileStorageException.class)
                .hasMessage("Unable to create file with ID: %s", id)
                .hasStackTraceContaining("Stream failed");
        assertThat(service.exists(id)).isFalse();
    }

    /**
     * Input stream that remembers whether it was closed.
     */
    static final class TrackingInputStream extends ByteArrayInputStream {

        private boolean closed;

        TrackingInputStream(final byte[] content) {
            super(content);
        }

        @Override
        public void close() throws IOException {
            closed = true;
            super.close();
        }

        boolean isClosed() {
            return closed;
        }
    }
}

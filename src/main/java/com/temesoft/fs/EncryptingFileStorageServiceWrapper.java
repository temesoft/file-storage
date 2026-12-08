package com.temesoft.fs;

import javax.crypto.SecretKey;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.Arrays;
import java.util.Objects;

/**
 * A transparent, chunked-encryption decorator for any {@link FileStorageService}.
 * This wrapper provides data-at-rest protection by encrypting content before it is written
 * to the underlying storage and decrypting it upon retrieval. Files are processed in
 * discrete chunks to allow for efficient random-access reads (range requests) without
 * needing to decrypt the entire file, and streams are encrypted and decrypted one chunk at a time.
 * <p>
 * <b>Storage Layout:</b>
 * <pre>
 * [Header]                       - Metadata (version, chunkSize, etc.)
 * [Encrypted Chunk 0]            - [12-byte nonce][ciphertext + 16-byte GCM tag]
 * [Encrypted Chunk 1]            - [12-byte nonce][ciphertext + 16-byte GCM tag]
 * ...
 * </pre>
 * Every read checks that the header's chunk count matches its plaintext size, and full reads and {@link #getSize}
 * check that the stored length matches the header exactly, so a stored file that was cut short, extended or had its
 * header edited is rejected with a {@link FileStorageException}.
 *
 * @param <T> The type of file identifier used by the service.
 */
public class EncryptingFileStorageServiceWrapper<T> implements FileStorageServiceWrapper<T> {

    private static final int MAX_IN_MEMORY_SIZE = Integer.MAX_VALUE - 8;

    private final FileStorageService<T> delegate;
    private final FileStorageCryptor cryptor;
    private final int chunkSize;

    public EncryptingFileStorageServiceWrapper(
            final FileStorageService<T> service,
            final FileStorageCryptor cryptor,
            final int chunkSize
    ) {
        this.delegate = Objects.requireNonNull(service, "service must not be null");
        this.cryptor = Objects.requireNonNull(cryptor, "cryptor must not be null");
        if (chunkSize <= 0) {
            throw new IllegalArgumentException("chunkSize must be > 0");
        }
        this.chunkSize = chunkSize;
    }

    /**
     * @return The underlying (decorated) file storage service.
     */
    @Override
    public FileStorageService<T> getService() {
        return delegate;
    }

    /**
     * Checks if the file exists in the underlying storage.
     */
    @Override
    public boolean exists(final T id) throws FileStorageException {
        return delegate.exists(id);
    }

    /**
     * Retrieves the original plaintext size of the file.
     * Note: This is read from the encrypted header and will be smaller than the
     * actual size stored on disk due to encryption overhead (header and tags).
     *
     * @param id The file identifier.
     * @return The size of the file in bytes before encryption.
     * @throws FileStorageException if the header is invalid or does not match the stored length
     */
    @Override
    public long getSize(final T id) throws FileStorageException {
        final EncryptedFileHeader header = readHeader(id);
        final long storedSize = delegate.getSize(id);
        if (storedSize != expectedEncryptedSize(header)) {
            throw new FileStorageException("Stored encrypted file length " + storedSize
                    + " does not match its header (expected " + expectedEncryptedSize(header) + ")");
        }
        return header.plaintextSize();
    }

    /**
     * Encrypts and stores the provided byte array.
     */
    @Override
    public void create(final T id, final byte[] bytes) throws FileStorageException {
        Objects.requireNonNull(bytes, "bytes must not be null");
        final byte[] encrypted = encrypt(bytes);
        delegate.create(id, encrypted);
    }

    /**
     * Encrypts and stores the provided input stream of specified length, one chunk at a time. The input stream is
     * always closed.
     */
    @Override
    public void create(final T id, final InputStream inputStream, final long contentSize) throws FileStorageException {
        Objects.requireNonNull(inputStream, "inputStream must not be null");
        final EncryptedFileHeader header;
        final SecretKey key;
        try {
            if (contentSize < 0) {
                throw new IllegalArgumentException("contentSize must be >= 0");
            }
            header = cryptor.newHeader(contentSize, chunkSize);
            key = cryptor.resolveKey(header);
        } catch (final RuntimeException e) {
            closeQuietly(inputStream);
            throw e;
        }
        delegate.create(id, new EncryptingInputStream(inputStream, header, key), expectedEncryptedSize(header));
    }

    /**
     * Forwards the request to delete file to underlying storage service
     */
    @Override
    public void delete(final T id) throws FileStorageException {
        delegate.delete(id);
    }

    /**
     * Retrieves and decrypts the entire file content.
     */
    @Override
    public byte[] getBytes(final T id) throws FileStorageException {
        final byte[] encrypted = delegate.getBytes(id);
        return decrypt(encrypted);
    }

    /**
     * Retrieves and decrypts a specific range of the file.
     * This implementation is optimized to only fetch and decrypt the specific
     * chunks that overlap with the requested plaintext range. A range that ends past the end of the file is
     * clamped to the end of the file.
     *
     * @param id            The file identifier.
     * @param startPosition The inclusive start index in the plaintext.
     * @param endPosition   The exclusive end index in the plaintext.
     * @return The decrypted byte range.
     * @throws FileStorageException if the range is invalid or starts at or past the end of the file.
     */
    @Override
    public byte[] getBytes(final T id, final long startPosition, final long endPosition) throws FileStorageException {
        FileStorageSupport.checkRange(id, startPosition, endPosition);
        if (startPosition == endPosition) {
            return new byte[0];
        }

        final EncryptedFileHeader header = readHeader(id);
        final long plaintextSize = header.plaintextSize();
        final long end;
        try {
            end = FileStorageSupport.clampRangeEnd(startPosition, endPosition, plaintextSize);
        } catch (final IOException e) {
            throw new FileStorageException("Unable to get bytes range from file with ID: " + id, e);
        }

        final SecretKey key = cryptor.resolveKey(header);
        final int startChunk = Math.toIntExact(startPosition / header.chunkSize());
        final int endChunk = Math.toIntExact((end - 1) / header.chunkSize());

        final ByteArrayOutputStream output = new ByteArrayOutputStream(Math.toIntExact(end - startPosition));

        for (int chunkIndex = startChunk; chunkIndex <= endChunk; chunkIndex++) {
            final byte[] encryptedChunk = readEncryptedChunk(id, header, chunkIndex);
            final byte[] plaintextChunk = cryptor.decryptChunk(key, header, chunkIndex, encryptedChunk);

            final long chunkPlainStart = (long) chunkIndex * header.chunkSize();
            final int from = (int) Math.max(0, startPosition - chunkPlainStart);
            final int to = (int) Math.min(plaintextChunk.length, end - chunkPlainStart);

            if (from > to) {
                throw new FileStorageException("Invalid slice boundaries while reading encrypted range");
            }
            output.write(plaintextChunk, from, to - from);
        }

        return output.toByteArray();
    }

    /**
     * Returns a stream that reads and decrypts the file one chunk at a time. Reading fails with an
     * {@link IOException} when a chunk does not authenticate or the stored file is shorter or longer than its header
     * says.
     */
    @Override
    public InputStream getInputStream(final T id) throws FileStorageException {
        final InputStream encrypted = delegate.getInputStream(id);
        try {
            final byte[] fixedHeader = encrypted.readNBytes(EncryptedFileHeader.FIXED_PART_SIZE);
            if (fixedHeader.length < EncryptedFileHeader.FIXED_PART_SIZE) {
                throw new FileStorageException("Stored encrypted file is too short to contain a valid header");
            }
            final byte[] keyId = encrypted.readNBytes(keyIdLength(fixedHeader));
            final byte[] fullHeader = Arrays.copyOf(fixedHeader, fixedHeader.length + keyId.length);
            System.arraycopy(keyId, 0, fullHeader, fixedHeader.length, keyId.length);
            final EncryptedFileHeader header = parseHeaderBytes(fullHeader);
            return new DecryptingInputStream(encrypted, header, cryptor.resolveKey(header));
        } catch (final IOException e) {
            closeQuietly(encrypted);
            throw new FileStorageException("Unable to get input stream from file with ID: " + id, e);
        } catch (final RuntimeException e) {
            closeQuietly(encrypted);
            throw e;
        }
    }

    @Override
    public void deleteAll() throws FileStorageException {
        delegate.deleteAll();
    }

    /**
     * Describes the wrapper and storage type of implementation
     */
    @Override
    public String getStorageDescription() {
        return "Encrypted(" + delegate.getStorageDescription() + ")";
    }

    @Override
    public FileStorageIdService<T> getFileStorageIdService() {
        return delegate.getFileStorageIdService();
    }

    /**
     * Internal helper to handle the chunked encryption process.
     *
     * @param plaintext The raw bytes to encrypt.
     * @return The full binary payload (header + encrypted chunks).
     */
    private byte[] encrypt(final byte[] plaintext) {
        final EncryptedFileHeader header = cryptor.newHeader(plaintext.length, chunkSize);
        final SecretKey key = cryptor.resolveKey(header);
        final byte[] headerBytes = header.serialize();

        final ByteArrayOutputStream output = new ByteArrayOutputStream(Math.toIntExact(expectedEncryptedSize(header)));
        output.writeBytes(headerBytes);

        for (int chunkIndex = 0; chunkIndex < header.chunkCount(); chunkIndex++) {
            final int offset = chunkIndex * header.chunkSize();
            final int length = plaintextChunkSize(header, chunkIndex);
            final byte[] encryptedChunk = cryptor.encryptChunk(key, header, chunkIndex, plaintext, offset, length);
            output.writeBytes(encryptedChunk);
        }

        return output.toByteArray();
    }

    /**
     * Internal helper to handle the chunked decryption process for a full payload.
     *
     * @param encrypted The full binary payload read from storage.
     * @return The original plaintext bytes.
     */
    private byte[] decrypt(final byte[] encrypted) {
        if (encrypted.length < EncryptedFileHeader.FIXED_PART_SIZE) {
            throw new FileStorageException("Encrypted payload is too short to contain a header");
        }

        final EncryptedFileHeader header = parseHeader(encrypted);
        if (encrypted.length != expectedEncryptedSize(header)) {
            throw new FileStorageException("Stored encrypted file length " + encrypted.length
                    + " does not match its header (expected " + expectedEncryptedSize(header) + ")");
        }
        if (header.plaintextSize() > MAX_IN_MEMORY_SIZE) {
            throw new FileStorageException("Encrypted file is too large to read into a byte array; use getInputStream()");
        }
        final SecretKey key = cryptor.resolveKey(header);

        final ByteArrayOutputStream output = new ByteArrayOutputStream((int) header.plaintextSize());
        int offset = header.headerSize();

        for (int chunkIndex = 0; chunkIndex < header.chunkCount(); chunkIndex++) {
            final int encryptedChunkSize = cryptor.encryptedChunkSize(plaintextChunkSize(header, chunkIndex));
            final byte[] encryptedChunk = Arrays.copyOfRange(encrypted, offset, offset + encryptedChunkSize);
            final byte[] plaintextChunk = cryptor.decryptChunk(key, header, chunkIndex, encryptedChunk);
            output.writeBytes(plaintextChunk);
            offset += encryptedChunkSize;
        }

        return output.toByteArray();
    }

    /**
     * Reads and parses the {@link EncryptedFileHeader} from the underlying storage.
     *
     * @param id The file identifier.
     * @return The parsed header.
     */
    private EncryptedFileHeader readHeader(final T id) {
        final byte[] fixedHeader = delegate.getBytes(id, 0, EncryptedFileHeader.FIXED_PART_SIZE);
        if (fixedHeader.length < EncryptedFileHeader.FIXED_PART_SIZE) {
            throw new FileStorageException("Stored encrypted file is too short to contain a valid header");
        }

        final int keyIdLength = keyIdLength(fixedHeader);
        if (keyIdLength == 0) {
            return parseHeaderBytes(fixedHeader);
        }
        final int totalHeaderSize = EncryptedFileHeader.FIXED_PART_SIZE + keyIdLength;
        final byte[] fullHeader = delegate.getBytes(id, 0, totalHeaderSize);
        if (fullHeader.length < totalHeaderSize) {
            throw new FileStorageException("Stored encrypted file header is incomplete");
        }

        return parseHeaderBytes(fullHeader);
    }

    /**
     * Parses the binary header from an encrypted payload already loaded into memory.
     *
     * @param encrypted The full encrypted byte array.
     * @return The parsed {@link EncryptedFileHeader}.
     * @throws FileStorageException if the byte array is too short or the header is malformed.
     */
    private EncryptedFileHeader parseHeader(final byte[] encrypted) {
        final int totalHeaderSize = EncryptedFileHeader.FIXED_PART_SIZE + keyIdLength(encrypted);

        if (encrypted.length < totalHeaderSize) {
            throw new FileStorageException("Encrypted payload does not contain the full header");
        }

        return parseHeaderBytes(Arrays.copyOfRange(encrypted, 0, totalHeaderSize));
    }

    /**
     * Parses header bytes and checks that the chunk count matches the plaintext size.
     */
    private static EncryptedFileHeader parseHeaderBytes(final byte[] headerBytes) {
        final EncryptedFileHeader header;
        try {
            header = EncryptedFileHeader.parse(headerBytes);
        } catch (final IllegalArgumentException e) {
            throw new FileStorageException("Stored file is not a valid encrypted file: " + e.getMessage(), e);
        }
        final long expectedChunkCount = (header.plaintextSize() + header.chunkSize() - 1L) / header.chunkSize();
        if (header.chunkCount() != expectedChunkCount) {
            throw new FileStorageException("Encrypted file header is inconsistent: chunk count " + header.chunkCount()
                    + " does not match plaintext size " + header.plaintextSize());
        }
        return header;
    }

    /**
     * Returns the key id length from the fixed header part, after checking the magic bytes so that a file which is
     * not encrypted is reported as such rather than as a truncated header.
     */
    private static int keyIdLength(final byte[] headerBytes) {
        if (!Arrays.equals(headerBytes, 0, EncryptedFileHeader.MAGIC.length,
                EncryptedFileHeader.MAGIC, 0, EncryptedFileHeader.MAGIC.length)) {
            throw new FileStorageException("Stored file is not a valid encrypted file: Invalid encrypted file header magic");
        }
        return ((headerBytes[30] & 0xFF) << 8) | (headerBytes[31] & 0xFF);
    }

    /**
     * Returns the plaintext size of a chunk: the chunk size for every chunk but the last one.
     */
    private static int plaintextChunkSize(final EncryptedFileHeader header, final int chunkIndex) {
        return (int) Math.min(header.chunkSize(), header.plaintextSize() - (long) chunkIndex * header.chunkSize());
    }

    /**
     * Returns the exact stored length of a file with the given header.
     */
    private long expectedEncryptedSize(final EncryptedFileHeader header) {
        if (header.chunkCount() == 0) {
            return header.headerSize();
        }
        final int lastChunk = header.chunkCount() - 1;
        return header.headerSize()
                + (long) lastChunk * cryptor.encryptedChunkSize(header.chunkSize())
                + cryptor.encryptedChunkSize(plaintextChunkSize(header, lastChunk));
    }

    /**
     * Reads a specific encrypted chunk from the underlying storage. Every chunk before the last one is full-sized,
     * so its offset is the header size plus the index times the encrypted size of a full chunk.
     *
     * @param id         The file identifier.
     * @param header     The file header used to calculate offsets.
     * @param chunkIndex The zero-based index of the chunk to retrieve.
     * @return The raw encrypted chunk bytes (including nonce and tag).
     * @throws FileStorageException if the physical read from the underlying service fails.
     */
    private byte[] readEncryptedChunk(final T id, final EncryptedFileHeader header, final int chunkIndex) {
        final long encryptedStart = header.headerSize() + (long) chunkIndex * cryptor.encryptedChunkSize(header.chunkSize());
        final long encryptedEnd = encryptedStart + cryptor.encryptedChunkSize(plaintextChunkSize(header, chunkIndex));
        return delegate.getBytes(id, encryptedStart, encryptedEnd);
    }

    private static void closeQuietly(final InputStream inputStream) {
        try {
            inputStream.close();
        } catch (final IOException ignored) {
            // nothing more can be done
        }
    }

    /**
     * Produces the header followed by the encrypted chunks, reading the plaintext source one chunk at a time.
     */
    private final class EncryptingInputStream extends InputStream {

        private final InputStream source;
        private final EncryptedFileHeader header;
        private final SecretKey key;
        private byte[] current;
        private int position;
        private int nextChunk;

        EncryptingInputStream(final InputStream source, final EncryptedFileHeader header, final SecretKey key) {
            this.source = source;
            this.header = header;
            this.key = key;
            this.current = header.serialize();
        }

        private boolean fill() throws IOException {
            while (position >= current.length) {
                if (nextChunk >= header.chunkCount()) {
                    return false;
                }
                final int length = plaintextChunkSize(header, nextChunk);
                final byte[] plaintext = source.readNBytes(length);
                if (plaintext.length < length) {
                    throw new IOException("InputStream ended before contentSize bytes were read");
                }
                current = cryptor.encryptChunk(key, header, nextChunk, plaintext, 0, length);
                position = 0;
                nextChunk++;
            }
            return true;
        }

        @Override
        public int read() throws IOException {
            if (!fill()) {
                return -1;
            }
            return current[position++] & 0xFF;
        }

        @Override
        public int read(final byte[] buffer, final int offset, final int length) throws IOException {
            Objects.checkFromIndexSize(offset, length, buffer.length);
            if (length == 0) {
                return 0;
            }
            if (!fill()) {
                return -1;
            }
            final int count = Math.min(length, current.length - position);
            System.arraycopy(current, position, buffer, offset, count);
            position += count;
            return count;
        }

        @Override
        public void close() throws IOException {
            source.close();
        }
    }

    /**
     * Decrypts the stored chunks one at a time, after the header was read from the stream.
     */
    private final class DecryptingInputStream extends InputStream {

        private final InputStream source;
        private final EncryptedFileHeader header;
        private final SecretKey key;
        private byte[] current = new byte[0];
        private int position;
        private int nextChunk;
        private boolean finished;

        DecryptingInputStream(final InputStream source, final EncryptedFileHeader header, final SecretKey key) {
            this.source = source;
            this.header = header;
            this.key = key;
        }

        private boolean fill() throws IOException {
            while (position >= current.length) {
                if (finished) {
                    return false;
                }
                if (nextChunk >= header.chunkCount()) {
                    if (source.read() != -1) {
                        throw new IOException("Stored encrypted file is longer than its header says");
                    }
                    finished = true;
                    return false;
                }
                final int encryptedLength = cryptor.encryptedChunkSize(plaintextChunkSize(header, nextChunk));
                final byte[] encryptedChunk = source.readNBytes(encryptedLength);
                if (encryptedChunk.length < encryptedLength) {
                    throw new IOException("Stored encrypted file ended prematurely at chunk " + nextChunk);
                }
                try {
                    current = cryptor.decryptChunk(key, header, nextChunk, encryptedChunk);
                } catch (final FileStorageException e) {
                    throw new IOException(e.getMessage(), e);
                }
                position = 0;
                nextChunk++;
            }
            return true;
        }

        @Override
        public int read() throws IOException {
            if (!fill()) {
                return -1;
            }
            return current[position++] & 0xFF;
        }

        @Override
        public int read(final byte[] buffer, final int offset, final int length) throws IOException {
            Objects.checkFromIndexSize(offset, length, buffer.length);
            if (length == 0) {
                return 0;
            }
            if (!fill()) {
                return -1;
            }
            final int count = Math.min(length, current.length - position);
            System.arraycopy(current, position, buffer, offset, count);
            position += count;
            return count;
        }

        @Override
        public void close() throws IOException {
            source.close();
        }
    }
}

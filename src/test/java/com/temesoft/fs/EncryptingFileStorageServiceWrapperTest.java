package com.temesoft.fs;

import org.junit.jupiter.api.Test;

import javax.crypto.SecretKey;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Map;
import java.util.UUID;

import static java.nio.charset.StandardCharsets.ISO_8859_1;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class EncryptingFileStorageServiceWrapperTest {

    private static final String KEY_1 = "V3dYQjZ2cWJ5QjVyR0t3Y0tVS2N6N0pqZGRxNzR2cVg=";
    private static final String KEY_2 = "MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY=";
    private static final int CHUNK_SIZE = 100;
    private static final int HEADER_SIZE = EncryptedFileHeader.FIXED_PART_SIZE + "test".length();
    private static final int ENCRYPTED_CHUNK_SIZE = AesGcmChunkedFileStorageCryptor.NONCE_LENGTH + CHUNK_SIZE
            + AesGcmChunkedFileStorageCryptor.TAG_LENGTH_BYTES;
    private static final int PLAINTEXT_SIZE_OFFSET = 10;

    private final FileStorageService<UUID> fileStorageService = new InMemoryFileStorageServiceImpl<>(UUIDFileStorageId::new, true);
    private final FileStorageCryptor fileStorageCryptor = new AesGcmChunkedFileStorageCryptor("test", KEY_1);
    private final FileStorageService<UUID> encryptingService =
            new EncryptingFileStorageServiceWrapper<>(fileStorageService, fileStorageCryptor, CHUNK_SIZE);

    @Test
    public void testConstructor() {
        assertThatThrownBy(() -> new EncryptingFileStorageServiceWrapper<>(null, fileStorageCryptor, 1024))
                .isInstanceOf(NullPointerException.class)
                .hasMessage("service must not be null");

        assertThatThrownBy(() -> new EncryptingFileStorageServiceWrapper<>(fileStorageService, null, 1024))
                .isInstanceOf(NullPointerException.class)
                .hasMessage("cryptor must not be null");

        assertThatThrownBy(() -> new EncryptingFileStorageServiceWrapper<>(fileStorageService, fileStorageCryptor, -12))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("chunkSize must be > 0");
    }

    @Test
    public void testCreateFromStream_EncryptsAndReadsBackSameContent() throws Exception {
        final var id = UUID.randomUUID();
        final var content = FileStorageContract.randomContent();
        encryptingService.create(id, new ByteArrayInputStream(content), content.length);
        final var stored = fileStorageService.getBytes(id);
        assertThat(stored).hasSize(HEADER_SIZE + 10 * ENCRYPTED_CHUNK_SIZE
                + AesGcmChunkedFileStorageCryptor.NONCE_LENGTH + 24 + AesGcmChunkedFileStorageCryptor.TAG_LENGTH_BYTES);
        assertThat(new String(stored, ISO_8859_1))
                .doesNotContain(new String(content, 0, 40, ISO_8859_1));
        assertThat(encryptingService.getSize(id)).isEqualTo(content.length);
        assertThat(encryptingService.getBytes(id)).isEqualTo(content);
        try (final var inputStream = encryptingService.getInputStream(id)) {
            assertThat(inputStream.readAllBytes()).isEqualTo(content);
        }
    }

    @Test
    public void testCreateFromStream_EmptyContent() throws Exception {
        final var id = UUID.randomUUID();
        encryptingService.create(id, new ByteArrayInputStream(new byte[0]), 0);
        assertThat(encryptingService.getSize(id)).isZero();
        assertThat(encryptingService.getBytes(id)).isEmpty();
        try (final var inputStream = encryptingService.getInputStream(id)) {
            assertThat(inputStream.readAllBytes()).isEmpty();
        }
    }

    @Test
    public void testCreateFromStream_FailsWhenStreamIsShorterThanContentSize() {
        final var id = UUID.randomUUID();
        final var stream = new FileStorageContract.TrackingInputStream(new byte[500]);
        assertThatThrownBy(() -> encryptingService.create(id, stream, 1024))
                .isInstanceOf(FileStorageException.class)
                .hasMessage("Unable to create file with ID: %s", id)
                .hasRootCauseMessage("InputStream ended before contentSize bytes were read");
        assertThat(stream.isClosed()).isTrue();
        assertThat(encryptingService.exists(id)).isFalse();
    }

    @Test
    public void testCreateFromStream_ClosesStreamWhenContentSizeIsInvalid() {
        final var stream = new FileStorageContract.TrackingInputStream(new byte[10]);
        assertThatThrownBy(() -> encryptingService.create(UUID.randomUUID(), stream, -1))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("contentSize must be >= 0");
        assertThat(stream.isClosed()).isTrue();
    }

    @Test
    public void testCreateFromStream_AlwaysClosesStream() {
        FileStorageContract.assertCreateClosesStream(encryptingService, UUID.randomUUID());
    }

    @Test
    public void testGetBytesRange_ClampsToEndAndRejectsInvalidRanges() {
        FileStorageContract.assertRangeContract(encryptingService, UUID.randomUUID());
    }

    @Test
    public void testGetBytesRange_SpansSeveralChunks() {
        final var id = UUID.randomUUID();
        final var content = FileStorageContract.randomContent();
        encryptingService.create(id, content);
        assertThat(encryptingService.getBytes(id, 99, 301)).isEqualTo(Arrays.copyOfRange(content, 99, 301));
        assertThat(encryptingService.getBytes(id, 1000, 1024)).isEqualTo(Arrays.copyOfRange(content, 1000, 1024));
    }

    @Test
    public void testTamperedChunk_IsRejected() {
        final var id = storeEncrypted();
        final var stored = fileStorageService.getBytes(id);
        stored[HEADER_SIZE + ENCRYPTED_CHUNK_SIZE + 20] ^= 1;
        replaceStored(id, stored);
        assertThatThrownBy(() -> encryptingService.getBytes(id)).isInstanceOf(FileStorageException.class);
        assertThatThrownBy(() -> encryptingService.getBytes(id, 100, 110)).isInstanceOf(FileStorageException.class);
        assertThatThrownBy(() -> encryptingService.getInputStream(id).readAllBytes())
                .isInstanceOf(IOException.class);
    }

    @Test
    public void testSwappedChunks_AreRejected() {
        final var id = storeEncrypted();
        final var stored = fileStorageService.getBytes(id);
        final var first = Arrays.copyOfRange(stored, HEADER_SIZE, HEADER_SIZE + ENCRYPTED_CHUNK_SIZE);
        System.arraycopy(stored, HEADER_SIZE + ENCRYPTED_CHUNK_SIZE, stored, HEADER_SIZE, ENCRYPTED_CHUNK_SIZE);
        System.arraycopy(first, 0, stored, HEADER_SIZE + ENCRYPTED_CHUNK_SIZE, ENCRYPTED_CHUNK_SIZE);
        replaceStored(id, stored);
        assertThatThrownBy(() -> encryptingService.getBytes(id)).isInstanceOf(FileStorageException.class);
        assertThatThrownBy(() -> encryptingService.getBytes(id, 0, 10)).isInstanceOf(FileStorageException.class);
    }

    @Test
    public void testHeaderWithChangedPlaintextSize_IsRejected() {
        final var id = storeEncrypted();
        final var stored = fileStorageService.getBytes(id);
        ByteBuffer.wrap(stored).putLong(PLAINTEXT_SIZE_OFFSET, 1050);
        replaceStored(id, stored);
        assertThatThrownBy(() -> encryptingService.getBytes(id)).isInstanceOf(FileStorageException.class);
        assertThatThrownBy(() -> encryptingService.getBytes(id, 0, 10)).isInstanceOf(FileStorageException.class);
    }

    @Test
    public void testHeaderWithInconsistentChunkCount_IsRejected() {
        final var id = storeEncrypted();
        final var stored = fileStorageService.getBytes(id);
        ByteBuffer.wrap(stored).putLong(PLAINTEXT_SIZE_OFFSET, 5000);
        replaceStored(id, stored);
        assertThatThrownBy(() -> encryptingService.getSize(id))
                .isInstanceOf(FileStorageException.class)
                .hasMessage("Encrypted file header is inconsistent: chunk count 11 does not match plaintext size 5000");
        assertThatThrownBy(() -> encryptingService.getBytes(id, 2000, 2010))
                .isInstanceOf(FileStorageException.class)
                .hasMessageStartingWith("Encrypted file header is inconsistent");
    }

    @Test
    public void testTruncatedFile_IsRejected() {
        final var id = storeEncrypted();
        final var stored = fileStorageService.getBytes(id);
        replaceStored(id, Arrays.copyOf(stored, stored.length - 52));
        assertThatThrownBy(() -> encryptingService.getSize(id))
                .isInstanceOf(FileStorageException.class)
                .hasMessage("Stored encrypted file length %d does not match its header (expected %d)",
                        stored.length - 52, stored.length);
        assertThatThrownBy(() -> encryptingService.getBytes(id))
                .isInstanceOf(FileStorageException.class)
                .hasMessage("Stored encrypted file length %d does not match its header (expected %d)",
                        stored.length - 52, stored.length);
        assertThatThrownBy(() -> encryptingService.getInputStream(id).readAllBytes())
                .isInstanceOf(IOException.class)
                .hasMessage("Stored encrypted file ended prematurely at chunk 10");
    }

    @Test
    public void testFileWithTrailingData_IsRejected() {
        final var id = storeEncrypted();
        final var stored = fileStorageService.getBytes(id);
        replaceStored(id, Arrays.copyOf(stored, stored.length + 7));
        assertThatThrownBy(() -> encryptingService.getBytes(id))
                .isInstanceOf(FileStorageException.class)
                .hasMessage("Stored encrypted file length %d does not match its header (expected %d)",
                        stored.length + 7, stored.length);
        assertThatThrownBy(() -> encryptingService.getInputStream(id).readAllBytes())
                .isInstanceOf(IOException.class)
                .hasMessage("Stored encrypted file is longer than its header says");
    }

    @Test
    public void testPlaintextFile_IsRejected() {
        final var id = UUID.randomUUID();
        fileStorageService.create(id, FileStorageContract.randomContent());
        assertThatThrownBy(() -> encryptingService.getBytes(id))
                .isInstanceOf(FileStorageException.class)
                .hasMessage("Stored file is not a valid encrypted file: Invalid encrypted file header magic");
        assertThatThrownBy(() -> encryptingService.getSize(id))
                .isInstanceOf(FileStorageException.class)
                .hasMessage("Stored file is not a valid encrypted file: Invalid encrypted file header magic");
        assertThatThrownBy(() -> encryptingService.getInputStream(id))
                .isInstanceOf(FileStorageException.class)
                .hasMessage("Stored file is not a valid encrypted file: Invalid encrypted file header magic");
    }

    @Test
    public void testKeyRotation_ReadsFilesWrittenWithPreviousKey() {
        final var id = storeEncrypted();
        final var rotated = new EncryptingFileStorageServiceWrapper<>(fileStorageService,
                new AesGcmChunkedFileStorageCryptor("next", Map.<String, SecretKey>of(
                        "test", AesGcmChunkedFileStorageCryptor.decodeAesKey(KEY_1),
                        "next", AesGcmChunkedFileStorageCryptor.decodeAesKey(KEY_2))),
                CHUNK_SIZE);
        final var newId = UUID.randomUUID();
        final var content = FileStorageContract.randomContent();
        rotated.create(newId, content);
        assertThat(rotated.getBytes(id)).isEqualTo(encryptingService.getBytes(id));
        assertThat(rotated.getBytes(newId)).isEqualTo(content);
        assertThatThrownBy(() -> encryptingService.getBytes(newId)).isInstanceOf(RuntimeException.class);
    }

    private UUID storeEncrypted() {
        final var id = UUID.randomUUID();
        encryptingService.create(id, FileStorageContract.randomContent());
        return id;
    }

    private void replaceStored(final UUID id, final byte[] stored) {
        fileStorageService.delete(id);
        fileStorageService.create(id, stored);
    }
}

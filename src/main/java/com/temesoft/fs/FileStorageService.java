package com.temesoft.fs;

import java.io.InputStream;

/**
 * Interface for file storage service.
 * <p>
 * {@code create(...)} checks that the file does not exist and then writes it. These are two separate steps, so
 * {@code create(...)} is not safe against concurrent writers of the same id: when two callers create the same id at the
 * same time, both may succeed and the last write wins.
 */
public interface FileStorageService<T> {

    /**
     * Checks by id if file exists, and if it does - returns true
     *
     * @param id - file id
     * @throws FileStorageException - thrown when unable to verify file existence
     */
    boolean exists(T id) throws FileStorageException;

    /**
     * Checks by id if file does not exist, and if it does - returns false
     *
     * @param id - file id
     * @throws FileStorageException - thrown when unable to verify file existence
     */
    default boolean doesNotExist(T id) throws FileStorageException {
        return !exists(id);
    }

    /**
     * Returns size of file content in bytes using provided id
     *
     * @param id - file id
     * @return - size of file in bytes
     * @throws FileStorageException - thrown when unable to get size of file
     */
    long getSize(T id) throws FileStorageException;

    /**
     * Creates file using provided id and byte array. Fails when the file already exists (see the class description for
     * concurrent writers).
     *
     * @param id    - file id
     * @param bytes - byte array of content
     * @throws FileStorageException - thrown when unable to create file
     */
    void create(T id, byte[] bytes) throws FileStorageException;

    /**
     * Creates file using provided id and byte array, when overwrite is TRUE, tries to delete the file before creation
     *
     * @param id        - file id
     * @param bytes     - byte array of content
     * @param overwrite - flag signifying optional deletion of existing file prior to creation, when set to TRUE
     * @throws FileStorageException - thrown when unable to delete or create file
     */
    default void create(T id, byte[] bytes, boolean overwrite) throws FileStorageException {
        if (overwrite) {
            deleteIfExists(id);
        }
        create(id, bytes);
    }

    /**
     * Creates file using provided id and input stream. Fails when the file already exists (see the class description
     * for concurrent writers). The input stream is always closed, whether the call succeeds or fails.
     *
     * @param id          - file id
     * @param inputStream - input stream of content; closed by this method
     * @param contentSize - size of content in bytes
     * @throws FileStorageException - thrown when unable to create file
     */
    void create(T id, InputStream inputStream, long contentSize) throws FileStorageException;

    /**
     * Creates file using provided id and input stream, when overwrite is TRUE, tries to delete the file before creation
     *
     * @param id          - file id
     * @param inputStream - input stream of content
     * @param contentSize - size of content in bytes
     * @param overwrite   - flag signifying optional deletion of existing file prior to creation, when set to TRUE
     * @throws FileStorageException - thrown when unable to delete or create file
     */
    default void create(T id, InputStream inputStream, long contentSize, boolean overwrite) throws FileStorageException {
        if (overwrite) {
            deleteIfExists(id);
        }
        create(id, inputStream, contentSize);
    }

    /**
     * Deletes file using provided id
     *
     * @param id - file id
     * @throws FileStorageException - thrown when unable to delete file
     */
    void delete(T id) throws FileStorageException;

    /**
     * Deletes file if it exists and if it does not exist simply returns
     *
     * @param id - file id
     * @throws FileStorageException - thrown when unable to delete file
     */
    default void deleteIfExists(T id) throws FileStorageException {
        if (exists(id)) {
            delete(id);
        }
    }

    /**
     * Returns byte array of file content using provided id
     *
     * @param id - file id
     * @return - byte array of file content
     * @throws FileStorageException - thrown when unable to get bytes of file
     */
    byte[] getBytes(T id) throws FileStorageException;

    /**
     * Returns byte array range of file content using provided id, startPosition and endPosition.
     * A range that ends past the end of the file returns the bytes up to the end of the file; an empty range
     * ({@code startPosition == endPosition}) returns an empty array.
     *
     * @param id            - file id
     * @param startPosition - start position of byte array to return, inclusive.
     * @param endPosition   - end position of byte array to return, exclusive.
     * @return - byte array range of file content
     * @throws FileStorageException - thrown when the file does not exist, {@code startPosition} is negative,
     *                              {@code endPosition} is before {@code startPosition}, a non-empty range starts at or
     *                              past the end of the file, or the range cannot be read
     */
    byte[] getBytes(T id, long startPosition, long endPosition) throws FileStorageException;

    /**
     * Returns input stream of file content using provided id
     *
     * @param id - file id
     * @return - input stream of file content
     * @throws FileStorageException - thrown when unable to get input stream of file
     */
    InputStream getInputStream(T id) throws FileStorageException;

    /**
     * Deletes all files stored by this service. Only the files are removed: the root directory, bucket or container
     * is kept. Implementations provided by this library refuse to run this unless it was allowed when the service
     * was created ({@code allowDeleteAll} constructor argument or the {@code allow-delete-all} property).
     *
     * @throws FileStorageException - when deleteAll() is not allowed or unable to delete all files
     */
    void deleteAll() throws FileStorageException;

    /**
     * Describes the storage type of implementation
     */
    String getStorageDescription();

    /**
     * Returns id service used in this file storage service
     */
    FileStorageIdService<T> getFileStorageIdService();

}
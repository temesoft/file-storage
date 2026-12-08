package com.temesoft.fs;

import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InputStream;

/**
 * Implementation for file storage service using Apache HDFS. All files are stored under a required absolute root path.
 */
public class HdfsFileStorageServiceImpl<T> implements FileStorageService<T> {

    private static final int BYTE_BUFFER_SIZE = 10_240;

    private final FileStorageIdService<T> fileStorageIdService;
    private final FileSystem hdfs;
    private final Path rootPath;
    private final boolean allowDeleteAll;

    /**
     * Constructor taking {@link FileStorageIdService}, {@link FileSystem} and root path as arguments to set up HDFS file
     * storage, with {@link #deleteAll()} disabled
     */
    public HdfsFileStorageServiceImpl(final FileStorageIdService<T> fileStorageIdService,
                                      final FileSystem hdfs,
                                      final String rootPath) {
        this(fileStorageIdService, hdfs, rootPath, false);
    }

    /**
     * Constructor taking {@link FileStorageIdService}, {@link FileSystem} and root path as arguments to set up HDFS file
     * storage
     *
     * @param fileStorageIdService - id service
     * @param hdfs                 - HDFS file system
     * @param rootPath             - absolute path all files are stored under, for example {@code /data/docs};
     *                             must not be {@code /}
     * @param allowDeleteAll       - when TRUE, {@link #deleteAll()} is allowed, otherwise it throws
     */
    public HdfsFileStorageServiceImpl(final FileStorageIdService<T> fileStorageIdService,
                                      final FileSystem hdfs,
                                      final String rootPath,
                                      final boolean allowDeleteAll) {
        if (rootPath == null || rootPath.isBlank()) {
            throw new IllegalArgumentException("HDFS root path is required");
        }
        final Path root = new Path(rootPath);
        if (!root.isAbsolute() || root.isRoot()) {
            throw new IllegalArgumentException("HDFS root path must be an absolute path other than '/': " + rootPath);
        }
        this.fileStorageIdService = fileStorageIdService;
        this.hdfs = hdfs;
        this.rootPath = root;
        this.allowDeleteAll = allowDeleteAll;
    }

    /**
     * Checks by id if file exists, and if it does - returns true
     *
     * @param id - file id
     * @throws FileStorageException - thrown when unable to verify file existence
     */
    @Override
    public boolean exists(final T id) throws FileStorageException {
        try {
            return hdfs.exists(resolve(id));
        } catch (IOException e) {
            throw new FileStorageException("Unable to verify file existence with ID: " + id, e);
        }
    }

    /**
     * Returns size of file content in bytes using provided id
     *
     * @param id - file id
     * @return - size of file in bytes
     * @throws FileStorageException - thrown when unable to get size of file
     */
    @Override
    public long getSize(final T id) throws FileStorageException {
        try {
            if (doesNotExist(id)) {
                throw new IOException("File does not exist");
            }
            return hdfs.getFileStatus(resolve(id)).getLen();
        } catch (Exception e) {
            throw new FileStorageException("Unable to get file size with ID: " + id, e);
        }
    }

    /**
     * Creates file using provided id and byte array
     *
     * @param id    - file id
     * @param bytes - byte array of content
     * @throws FileStorageException - thrown when unable to create file
     */
    @Override
    public void create(final T id, final byte[] bytes) throws FileStorageException {
        try {
            if (exists(id)) {
                throw new IOException("File already exist");
            }
            try (FSDataOutputStream outputStream = hdfs.create(resolve(id))) {
                outputStream.write(bytes);
                outputStream.hflush();
            }
        } catch (Exception e) {
            throw new FileStorageException("Unable to create file with ID: " + id, e);
        }
    }

    /**
     * Creates file using provided id and input stream. A partly written file is removed when reading the stream fails.
     *
     * @param id          - file id
     * @param inputStream - input stream of content
     * @param contentSize - size of content in bytes
     * @throws FileStorageException - thrown when unable to create file
     */
    @Override
    public void create(final T id, final InputStream inputStream, final long contentSize) throws FileStorageException {
        try (inputStream) {
            if (exists(id)) {
                throw new IOException("File already exist");
            }
            final Path path = resolve(id);
            try (FSDataOutputStream outputStream = hdfs.create(path)) {
                final byte[] buffer = new byte[BYTE_BUFFER_SIZE];
                int bytesRead;
                while ((bytesRead = inputStream.read(buffer)) != -1) {
                    outputStream.write(buffer, 0, bytesRead);
                }
                outputStream.hflush();
            } catch (IOException | RuntimeException e) {
                hdfs.delete(path, false);
                throw e;
            }
        } catch (Exception e) {
            throw new FileStorageException("Unable to create file with ID: " + id, e);
        }
    }

    /**
     * Deletes file using provided id
     *
     * @param id - file id
     * @throws FileStorageException - thrown when unable to delete file
     */
    @Override
    public void delete(final T id) throws FileStorageException {
        try {
            final Path path = resolve(id);
            if (!exists(id)) {
                throw new FileNotFoundException("File not found: " + path);
            }
            hdfs.delete(path, false);
        } catch (Exception e) {
            throw new FileStorageException("Unable to delete file with ID: " + id, e);
        }
    }

    /**
     * Returns byte array of file content using provided id
     *
     * @param id - file id
     * @return - byte array of file content
     * @throws FileStorageException - thrown when unable to get bytes of file
     */
    @Override
    public byte[] getBytes(final T id) throws FileStorageException {
        try {
            final Path path = resolve(id);
            if (!exists(id)) {
                throw new FileNotFoundException("File not found: " + path);
            }
            try (FSDataInputStream inputStream = hdfs.open(path)) {
                return inputStream.readAllBytes();
            }
        } catch (IOException e) {
            throw new FileStorageException("Unable to get bytes from file with ID: " + id, e);
        }
    }

    /**
     * Returns byte array range of file content using provided id, startPosition and endPosition
     *
     * @param id            - file id
     * @param startPosition - start position of byte array to return, inclusive.
     * @param endPosition   - end position of byte array to return, exclusive.
     * @return - byte array range of file content
     * @throws FileStorageException - thrown when unable to get bytes range of file
     */
    @Override
    public byte[] getBytes(final T id, final long startPosition, final long endPosition) throws FileStorageException {
        FileStorageSupport.checkRange(id, startPosition, endPosition);
        try {
            final Path path = resolve(id);
            if (!exists(id)) {
                throw new FileNotFoundException("File not found: " + path);
            }
            if (startPosition == endPosition) {
                return new byte[0];
            }
            final long end = FileStorageSupport.clampRangeEnd(startPosition, endPosition, hdfs.getFileStatus(path).getLen());
            final byte[] buffer = new byte[Math.toIntExact(end - startPosition)];
            try (FSDataInputStream inputStream = hdfs.open(path)) {
                inputStream.readFully(startPosition, buffer);
            }
            return buffer;
        } catch (IOException e) {
            throw new FileStorageException("Unable to get bytes range from file with ID: " + id, e);
        }
    }

    /**
     * Returns input stream of file content using provided id
     *
     * @param id - file id
     * @return - input stream of file content
     * @throws FileStorageException - thrown when unable to get input stream of file
     */
    @Override
    public InputStream getInputStream(final T id) throws FileStorageException {
        try {
            final Path path = resolve(id);
            if (!exists(id)) {
                throw new FileNotFoundException("File not found: " + path);
            }
            return hdfs.open(path);
        } catch (IOException e) {
            throw new FileStorageException("Unable to get input stream from file with ID: " + id, e);
        }
    }

    /**
     * Deletes all files and folders under the root path; the root path itself is kept
     *
     * @throws FileStorageException - when deleteAll() is not allowed for this instance or unable to delete all files
     */
    @Override
    public void deleteAll() throws FileStorageException {
        FileStorageSupport.checkDeleteAllAllowed(allowDeleteAll);
        try {
            if (hdfs.exists(rootPath)) {
                for (final FileStatus status : hdfs.listStatus(rootPath)) {
                    hdfs.delete(status.getPath(), true);
                }
            }
        } catch (IOException e) {
            throw new FileStorageException("Unable to delete all available files", e);
        }
    }

    /**
     * Describes the storage type of implementation
     */
    @Override
    public String getStorageDescription() {
        return "HDFS storage";
    }

    /**
     * Returns id service used in this file storage service
     */
    @Override
    public FileStorageIdService<T> getFileStorageIdService() {
        return fileStorageIdService;
    }

    private Path resolve(final T id) {
        return new Path(rootPath, FileStorageSupport.checkRelativePath(fileStorageIdService.fromId(id).generatePath()));
    }
}

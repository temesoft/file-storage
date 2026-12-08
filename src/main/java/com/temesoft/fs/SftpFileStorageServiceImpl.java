package com.temesoft.fs;

import com.jcraft.jsch.ChannelSftp;
import com.jcraft.jsch.JSch;
import com.jcraft.jsch.JSchException;
import com.jcraft.jsch.Session;
import com.jcraft.jsch.SftpException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.Closeable;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InputStream;
import java.util.Collection;
import java.util.Properties;
import java.util.Set;
import java.util.Vector;

/**
 * Implementation for file storage service using SFTP (jsch). Every call opens its own SSH session and closes it when
 * the call ends.
 */
public class SftpFileStorageServiceImpl<T> implements FileStorageService<T> {

    /**
     * Connect timeout used when none is given: 30 seconds
     */
    public static final int DEFAULT_CONNECT_TIMEOUT_MILLIS = 30_000;

    private static final Logger LOGGER = LoggerFactory.getLogger(SftpFileStorageServiceImpl.class);
    private static final String STRICT_HOST_KEY_CHECKING = "StrictHostKeyChecking";

    private final FileStorageIdService<T> fileStorageIdService;
    final String remoteHost;
    final int remotePort;
    final String username;
    final String password;
    final String privateKeyPath;
    final String passphrase;
    final String rootDirectory;
    final Properties configProperties;
    final String knownHostsPath;
    final int connectTimeoutMillis;
    private final boolean allowDeleteAll;

    /**
     * Constructor taking SFTP details as arguments to set up SFTP, with {@link #deleteAll()} disabled
     */
    public SftpFileStorageServiceImpl(final FileStorageIdService<T> fileStorageIdService,
                                      final String remoteHost,
                                      final int remotePort,
                                      final String username,
                                      final String password,
                                      final String rootDirectory,
                                      final Properties configProperties) {
        this(fileStorageIdService, remoteHost, remotePort, username, password, null, null, rootDirectory, configProperties);
    }

    /**
     * Constructor taking SFTP details including SSH key details as arguments to set up SFTP,
     * with {@link #deleteAll()} disabled
     */
    public SftpFileStorageServiceImpl(final FileStorageIdService<T> fileStorageIdService,
                                      final String remoteHost,
                                      final int remotePort,
                                      final String username,
                                      final String password,
                                      final String privateKeyPath,
                                      final String passphrase,
                                      final String rootDirectory,
                                      final Properties configProperties) {
        this(fileStorageIdService, remoteHost, remotePort, username, password, privateKeyPath, passphrase,
                rootDirectory, configProperties, null, DEFAULT_CONNECT_TIMEOUT_MILLIS, false);
    }

    /**
     * Constructor taking all SFTP details as arguments to set up SFTP
     *
     * @param fileStorageIdService - id service
     * @param remoteHost           - SFTP host
     * @param remotePort           - SFTP port
     * @param username             - user name
     * @param password             - password, may be null when a private key is used
     * @param privateKeyPath       - path to the private key, may be null
     * @param passphrase           - private key passphrase, may be null
     * @param rootDirectory        - existing directory all files are stored under
     * @param configProperties     - jsch session config, may be null
     * @param knownHostsPath       - path to a {@code known_hosts} file used to check the server's host key, may be null
     * @param connectTimeoutMillis - timeout for opening the SSH session and the SFTP channel, in milliseconds
     * @param allowDeleteAll       - when TRUE, {@link #deleteAll()} is allowed, otherwise it throws
     */
    public SftpFileStorageServiceImpl(final FileStorageIdService<T> fileStorageIdService,
                                      final String remoteHost,
                                      final int remotePort,
                                      final String username,
                                      final String password,
                                      final String privateKeyPath,
                                      final String passphrase,
                                      final String rootDirectory,
                                      final Properties configProperties,
                                      final String knownHostsPath,
                                      final int connectTimeoutMillis,
                                      final boolean allowDeleteAll) {
        if (connectTimeoutMillis <= 0) {
            throw new IllegalArgumentException("connectTimeoutMillis must be > 0");
        }
        this.fileStorageIdService = fileStorageIdService;
        this.remoteHost = remoteHost;
        this.remotePort = remotePort;
        this.username = username;
        this.password = password;
        this.privateKeyPath = privateKeyPath;
        this.passphrase = passphrase;
        this.rootDirectory = rootDirectory;
        this.configProperties = configProperties;
        this.knownHostsPath = knownHostsPath;
        this.connectTimeoutMillis = connectTimeoutMillis;
        this.allowDeleteAll = allowDeleteAll;
        if (configProperties != null && "no".equalsIgnoreCase(configProperties.getProperty(STRICT_HOST_KEY_CHECKING))) {
            LOGGER.warn("SFTP storage {}@{}:{} has StrictHostKeyChecking=no: the server's host key is not checked. "
                    + "Set a known hosts file instead.", username, remoteHost, remotePort);
        }
    }

    /**
     * Checks by id if file exists, and if it does - returns true
     *
     * @param id - file id
     * @throws FileStorageException - thrown when unable to verify file existence
     */
    @Override
    public boolean exists(final T id) throws FileStorageException {
        try (final SftpSession sftpSession = new SftpSession()) {
            return exists(sftpSession, id);
        } catch (JSchException e) {
            throw new FileStorageException("Unable to verify file stats with ID: " + id, e);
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
        try (final SftpSession sftpSession = new SftpSession()) {
            if (!exists(sftpSession, id)) {
                throw new IOException("File does not exist");
            }
            final String path = generatePath(id);
            sftpSession.getChannelSftp().cd(rootDirectory + FileStorageId.SEPARATOR + getParentPath(path));
            return sftpSession.getChannelSftp().stat(getFileName(path)).getSize();
        } catch (Exception e) {
            throw new FileStorageException("Unable to get file size with ID: " + id, e);
        }
    }

    @Override
    public void create(final T id, final byte[] bytes) throws FileStorageException {
        create(id, new ByteArrayInputStream(bytes), bytes.length);
    }

    /**
     * Creates file using provided id and input stream. A partly written file is removed when the upload fails.
     */
    @Override
    public void create(final T id, final InputStream inputStream, final long contentSize) throws FileStorageException {
        try (inputStream; final SftpSession sftpSession = new SftpSession()) {
            if (exists(sftpSession, id)) {
                throw new IOException("File already exist");
            }
            final String path = generatePath(id);
            final String fileName = getFileName(path);
            final ChannelSftp channel = sftpSession.getChannelSftp();
            channel.cd(rootDirectory);
            createDirectories(sftpSession, getParentPath(path));
            try {
                channel.put(inputStream, fileName);
            } catch (SftpException | RuntimeException e) {
                removeQuietly(channel, fileName);
                throw e;
            }
        } catch (Exception e) {
            throw new FileStorageException("Unable to create file with ID: " + id, e);
        }
    }

    @Override
    public void delete(final T id) throws FileStorageException {
        try (final SftpSession sftpSession = new SftpSession()) {
            final String path = generatePath(id);
            if (!exists(sftpSession, id)) {
                throw new FileNotFoundException("File not found: " + path);
            }
            sftpSession.getChannelSftp().cd(rootDirectory + FileStorageId.SEPARATOR + getParentPath(path));
            sftpSession.getChannelSftp().rm(getFileName(path));
        } catch (Exception e) {
            throw new FileStorageException("Unable to delete file with ID: " + id, e);
        }
    }

    @Override
    public byte[] getBytes(final T id) throws FileStorageException {
        try (final SftpSession sftpSession = new SftpSession()) {
            final String path = generatePath(id);
            sftpSession.getChannelSftp().cd(rootDirectory + FileStorageId.SEPARATOR + getParentPath(path));
            final ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
            sftpSession.getChannelSftp().get(getFileName(path), outputStream);
            return outputStream.toByteArray();
        } catch (SftpException | JSchException e) {
            throw new FileStorageException("Unable to get bytes from file with ID: " + id, e);
        }
    }

    @Override
    public byte[] getBytes(final T id, final long startPosition, final long endPosition) throws FileStorageException {
        FileStorageSupport.checkRange(id, startPosition, endPosition);
        try (final SftpSession sftpSession = new SftpSession()) {
            final String path = generatePath(id);
            final String fileName = getFileName(path);
            final ChannelSftp channel = sftpSession.getChannelSftp();
            channel.cd(rootDirectory + FileStorageId.SEPARATOR + getParentPath(path));
            final long size = channel.stat(fileName).getSize();
            if (startPosition == endPosition) {
                return new byte[0];
            }
            final long end = FileStorageSupport.clampRangeEnd(startPosition, endPosition, size);
            try (InputStream inputStream = channel.get(fileName, null, startPosition)) {
                return inputStream.readNBytes(Math.toIntExact(end - startPosition));
            }
        } catch (SftpException | JSchException | IOException e) {
            throw new FileStorageException("Unable to get bytes range from file with ID: " + id, e);
        }
    }

    @Override
    public InputStream getInputStream(final T id) throws FileStorageException {
        try (final SftpSession sftpSession = new SftpSession()) {
            final String path = generatePath(id);
            sftpSession.getChannelSftp().cd(rootDirectory + FileStorageId.SEPARATOR + getParentPath(path));
            final ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
            sftpSession.getChannelSftp().get(getFileName(path), outputStream);
            return new ByteArrayInputStream(outputStream.toByteArray());
        } catch (SftpException | JSchException e) {
            throw new FileStorageException("Unable to get input stream from file with ID: " + id, e);
        }
    }

    private static final Collection<String> NOT_DELETABLE = Set.of(".", "..");

    /**
     * Deletes all files and folders under the root directory; the root directory itself is kept
     *
     * @throws FileStorageException - when deleteAll() is not allowed for this instance or unable to delete all files
     */
    @Override
    public void deleteAll() throws FileStorageException {
        FileStorageSupport.checkDeleteAllAllowed(allowDeleteAll);
        try (final SftpSession sftpSession = new SftpSession()) {
            sftpSession.getChannelSftp().cd(rootDirectory);
            recursiveDelete(sftpSession.getChannelSftp(), rootDirectory);
        } catch (SftpException | JSchException e) {
            throw new FileStorageException("Unable to delete all available files", e);
        }
    }

    @Override
    public String getStorageDescription() {
        return "SFTP storage";
    }

    /**
     * Returns id service used in this file storage service
     */
    @Override
    public FileStorageIdService<T> getFileStorageIdService() {
        return fileStorageIdService;
    }

    /**
     * Removes all directories and files within them recursively
     */
    private void recursiveDelete(final ChannelSftp sftp, final String path) throws SftpException {
        final Vector<ChannelSftp.LsEntry> files = sftp.ls(path);
        for (ChannelSftp.LsEntry file : files) {
            if (!NOT_DELETABLE.contains(file.getFilename())) {
                final String filePath = path + "/" + file.getFilename();
                if (file.getAttrs().isDir()) {
                    recursiveDelete(sftp, filePath);
                    sftp.rmdir(filePath);
                } else {
                    sftp.rm(filePath);
                }
            }
        }
    }

    /**
     * Helper class establishes SFTP connection session and auto-closes the channel and the session once operation
     * is complete
     */
    private class SftpSession implements Closeable {

        private final Session session;
        private final ChannelSftp channelSftp;

        public SftpSession() throws JSchException {
            final JSch jsch = new JSch();
            if (knownHostsPath != null) {
                jsch.setKnownHosts(knownHostsPath);
            }
            if (privateKeyPath != null) {
                if (passphrase != null) {
                    jsch.addIdentity(privateKeyPath, passphrase);
                } else {
                    jsch.addIdentity(privateKeyPath);
                }
            }
            session = jsch.getSession(username, remoteHost, remotePort);
            if (password != null) {
                session.setPassword(password);
            }
            if (configProperties != null) {
                session.setConfig(configProperties);
            }
            try {
                session.connect(connectTimeoutMillis);
                channelSftp = (ChannelSftp) session.openChannel("sftp");
                channelSftp.connect(connectTimeoutMillis);
            } catch (JSchException | RuntimeException e) {
                session.disconnect();
                throw e;
            }
        }

        public ChannelSftp getChannelSftp() {
            return channelSftp;
        }

        @Override
        public void close() {
            channelSftp.disconnect();
            session.disconnect();
        }
    }

    /**
     * Method verifies if file exists, taking established/open SFTP session
     */
    private boolean exists(final SftpSession sftpSession, final T id) throws FileStorageException {
        try {
            sftpSession.getChannelSftp().lstat(rootDirectory + FileStorageId.SEPARATOR + generatePath(id));
            return true; // File exists
        } catch (SftpException e) {
            if (e.id == ChannelSftp.SSH_FX_NO_SUCH_FILE) {
                return false; // File does not exist
            }
            throw new FileStorageException("Unable to verify stats for file with ID: " + id, e);
        }
    }

    private String generatePath(final T id) {
        return FileStorageSupport.checkRelativePath(fileStorageIdService.fromId(id).generatePath());
    }

    private String getParentPath(final String fullPath) {
        if (!fullPath.contains(FileStorageId.SEPARATOR)) {
            return "";
        }
        return fullPath.substring(0, fullPath.lastIndexOf(FileStorageId.SEPARATOR));
    }

    private String getFileName(final String fullPath) {
        if (!fullPath.contains(FileStorageId.SEPARATOR)) {
            return fullPath;
        }
        return fullPath.substring(fullPath.lastIndexOf(FileStorageId.SEPARATOR) + 1);
    }

    /**
     * Creates the given relative folders below the current directory and changes into the last one
     */
    private void createDirectories(final SftpSession sftpSession, final String relativePath) throws SftpException {
        for (final String folder : relativePath.split(FileStorageId.SEPARATOR, -1)) {
            if (!folder.isEmpty()) {
                try {
                    sftpSession.getChannelSftp().cd(folder);
                } catch (SftpException e) {
                    sftpSession.getChannelSftp().mkdir(folder);
                    sftpSession.getChannelSftp().cd(folder);
                }
            }
        }
    }

    private static void removeQuietly(final ChannelSftp channel, final String fileName) {
        try {
            channel.rm(fileName);
        } catch (SftpException e) {
            LOGGER.debug("Unable to remove partly written file {}", fileName, e);
        }
    }
}

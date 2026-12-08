package com.temesoft.fs;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.github.ksuid.Ksuid;
import com.jcraft.jsch.ChannelSftp;
import com.jcraft.jsch.JSch;
import org.apache.commons.io.IOUtils;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.time.Duration;
import java.util.Properties;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.apache.commons.lang3.RandomStringUtils.secure;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatNoException;
import static org.assertj.core.api.AssertionsForClassTypes.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

@Testcontainers(disabledWithoutDocker = true)
class SftpFileStorageServiceImplTest {

    private static final byte[] BYTE_CONTENT = secure().nextAlphanumeric(1024).getBytes(UTF_8);
    private static final Ksuid FILE_ID = Ksuid.newKsuid();
    private static final String DOCKER_IMAGE = "jmcombs/sftp:latest";
    private static final String SFTP_HOST = "localhost";
    private static final int SFTP_PORT = 22;
    private static final String USERNAME = "test";
    private static final String PASSWORD = "password";
    private static final String SFTP_HOME = "/home/test";

    @Container
    private static final GenericContainer<?> sftpContainer = new GenericContainer<>(DockerImageName.parse(DOCKER_IMAGE))
            .withExposedPorts(SFTP_PORT)
            .withCommand(USERNAME + ":" + PASSWORD + ":::" + SFTP_HOME);


    private static FileStorageService<Ksuid> fileStorageService;

    @BeforeAll
    public static void setup() {
        sftpContainer.start();
        final Properties props = new Properties();
        props.setProperty("StrictHostKeyChecking", "no");
        fileStorageService = new LoggingFileStorageServiceWrapper<>(createService(KsuidFileStorageId::new, SFTP_HOME,
                props, null));
    }

    private static <T> SftpFileStorageServiceImpl<T> createService(final FileStorageIdService<T> idService,
                                                                   final String rootDirectory,
                                                                   final Properties props,
                                                                   final String knownHostsPath) {
        return new SftpFileStorageServiceImpl<>(
                idService,
                SFTP_HOST,
                sftpContainer.getMappedPort(SFTP_PORT),
                USERNAME,
                PASSWORD,
                null,
                null,
                rootDirectory,
                props,
                knownHostsPath,
                5_000,
                true
        );
    }

    private static Properties strictHostKeyChecking(final String value) {
        final var props = new Properties();
        props.setProperty("StrictHostKeyChecking", value);
        return props;
    }

    @AfterAll
    public static void teardown() {
        sftpContainer.stop();
    }

    @Test
    public void testFileStorageService() throws IOException {
        assertThatNoException().isThrownBy(() -> fileStorageService.create(FILE_ID, BYTE_CONTENT));
        assertThat(fileStorageService.getBytes(FILE_ID)).isEqualTo(BYTE_CONTENT);
        assertThat(fileStorageService.getSize(FILE_ID)).isEqualTo(BYTE_CONTENT.length);
        assertThat(fileStorageService.exists(FILE_ID)).isEqualTo(true);

        assertThat(fileStorageService.getBytes(FILE_ID, 2, 5))
                .isEqualTo(new byte[]{BYTE_CONTENT[2], BYTE_CONTENT[3], BYTE_CONTENT[4]});

        assertThat(IOUtils.toByteArray(fileStorageService.getInputStream(FILE_ID))).isEqualTo(BYTE_CONTENT);

        assertThatThrownBy(() -> fileStorageService.create(FILE_ID, BYTE_CONTENT))
                .isInstanceOf(FileStorageException.class)
                .hasMessage("Unable to create file with ID: %s", FILE_ID)
                .hasRootCauseMessage("File already exist");

        Assertions.assertThatThrownBy(() -> fileStorageService.create(FILE_ID, new ByteArrayInputStream(BYTE_CONTENT), BYTE_CONTENT.length))
                .isInstanceOf(FileStorageException.class)
                .hasMessage("Unable to create file with ID: %s", FILE_ID)
                .hasRootCauseMessage("File already exist");

        assertThatNoException().isThrownBy(() -> fileStorageService.delete(FILE_ID));
        assertThat(fileStorageService.getStorageDescription()).isNotEmpty();

        assertThatNoException().isThrownBy(() -> fileStorageService.
                create(FILE_ID, new ByteArrayInputStream(BYTE_CONTENT), BYTE_CONTENT.length));

        assertThatNoException().isThrownBy(() -> fileStorageService.deleteAll());
        Assertions.assertThatThrownBy(() -> fileStorageService.getBytes(FILE_ID))
                .isInstanceOf(FileStorageException.class)
                .hasMessage("Unable to get bytes from file with ID: %s", FILE_ID)
                .hasRootCauseMessage("SSH_FX_NO_SUCH_FILE: No such file");

        Assertions.assertThatThrownBy(() -> fileStorageService.getSize(FILE_ID))
                .isInstanceOf(FileStorageException.class)
                .hasMessage("Unable to get file size with ID: %s", FILE_ID);
    }

    @Test
    public void testFileStorageService_Exceptions() {
        assertThatThrownBy(() -> fileStorageService.getBytes(FILE_ID))
                .isInstanceOf(FileStorageException.class)
                .hasMessage("Unable to get bytes from file with ID: %s", FILE_ID)
                .hasRootCauseMessage("SSH_FX_NO_SUCH_FILE: No such file");

        assertThatThrownBy(() -> fileStorageService.getInputStream(FILE_ID))
                .isInstanceOf(FileStorageException.class)
                .hasMessage("Unable to get input stream from file with ID: %s", FILE_ID)
                .hasRootCauseMessage("SSH_FX_NO_SUCH_FILE: No such file");

        assertThatThrownBy(() -> fileStorageService.getBytes(FILE_ID, 10, 20))
                .isInstanceOf(FileStorageException.class)
                .hasMessage("Unable to get bytes range from file with ID: %s", FILE_ID)
                .hasRootCauseMessage("SSH_FX_NO_SUCH_FILE: No such file");

        assertThatThrownBy(() -> fileStorageService.delete(FILE_ID))
                .isInstanceOf(FileStorageException.class)
                .hasMessage("Unable to delete file with ID: %s", FILE_ID)
                .hasRootCauseMessage("File not found: %s", new KsuidFileStorageId(FILE_ID).generatePath());
    }

    @Test
    public void testGetBytesRange_ClampsToEndAndRejectsInvalidRanges() {
        FileStorageContract.assertRangeContract(fileStorageService, Ksuid.newKsuid());
    }

    @Test
    public void testCreateFromStream_AlwaysClosesStream() {
        FileStorageContract.assertCreateClosesStream(fileStorageService, Ksuid.newKsuid());
    }

    @Test
    public void testCreateFromStream_RemovesPartialFileWhenStreamFails() {
        FileStorageContract.assertFailedStreamLeavesNoFile(fileStorageService, Ksuid.newKsuid());
    }

    @Test
    public void testCreate_RejectsPathsOutsideRoot() {
        FileStorageContract.assertRejectsUnsafePaths(
                createService(FileStorageContract.literalPathIdService(), SFTP_HOME, strictHostKeyChecking("no"), null));
    }

    @Test
    public void testDeleteAll_DisabledByDefault() {
        final var service = new SftpFileStorageServiceImpl<>(KsuidFileStorageId::new, SFTP_HOST,
                sftpContainer.getMappedPort(SFTP_PORT), USERNAME, PASSWORD, SFTP_HOME, strictHostKeyChecking("no"));
        FileStorageContract.assertDeleteAllDisabled(service);
    }

    @Test
    public void testCreate_StoresFilesUnderRootDirectoryOtherThanLoginDirectory() throws Exception {
        final var session = new JSch().getSession(USERNAME, SFTP_HOST, sftpContainer.getMappedPort(SFTP_PORT));
        session.setPassword(PASSWORD);
        session.setConfig(strictHostKeyChecking("no"));
        session.connect(5_000);
        try {
            final var channel = (ChannelSftp) session.openChannel("sftp");
            channel.connect(5_000);
            channel.mkdir(SFTP_HOME + "/store");
            channel.disconnect();
        } finally {
            session.disconnect();
        }
        final var id = Ksuid.newKsuid();
        final var service = createService(KsuidFileStorageId::new, SFTP_HOME + "/store", strictHostKeyChecking("no"), null);
        final var homeView = createService(FileStorageContract.literalPathIdService(), SFTP_HOME,
                strictHostKeyChecking("no"), null);
        service.create(id, BYTE_CONTENT);
        final var pathInStore = "store/" + new KsuidFileStorageId(id).generatePath();
        assertThat(homeView.exists(pathInStore)).isTrue();
        assertThat(homeView.getBytes(pathInStore)).isEqualTo(BYTE_CONTENT);
        FileStorageContract.assertDeleteAllKeepsStorage(service, Ksuid.newKsuid(), Ksuid.newKsuid());
        assertThat(homeView.exists(pathInStore)).isFalse();
    }

    @Test
    public void testOperations_CloseSshSessionAfterEachCall() {
        final var id = Ksuid.newKsuid();
        fileStorageService.create(id, BYTE_CONTENT);
        fileStorageService.exists(id);
        fileStorageService.getSize(id);
        fileStorageService.getBytes(id);
        fileStorageService.getBytes(id, 1, 10);
        fileStorageService.delete(id);
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(Thread.getAllStackTraces().keySet())
                .noneMatch(thread -> thread.getName().startsWith("Connect thread")));
    }

    @Test
    public void testKnownHosts_RejectsUnknownHostKey() throws IOException {
        final var knownHosts = Files.createTempFile("known_hosts", "");
        final var service = createService(KsuidFileStorageId::new, SFTP_HOME, strictHostKeyChecking("yes"),
                knownHosts.toString());
        assertThatThrownBy(() -> service.exists(Ksuid.newKsuid()))
                .isInstanceOf(FileStorageException.class)
                .hasStackTraceContaining("HostKey");
    }

    @Test
    public void testKnownHosts_AcceptsKnownHostKey() throws Exception {
        final var knownHosts = Files.createTempFile("known_hosts", "");
        final var session = new JSch().getSession(USERNAME, SFTP_HOST, sftpContainer.getMappedPort(SFTP_PORT));
        session.setPassword(PASSWORD);
        session.setConfig(strictHostKeyChecking("no"));
        session.connect(5_000);
        final var hostKey = session.getHostKey();
        session.disconnect();
        Files.writeString(knownHosts, hostKey.getHost() + " " + hostKey.getType() + " " + hostKey.getKey() + "\n");
        final var id = Ksuid.newKsuid();
        final var service = createService(KsuidFileStorageId::new, SFTP_HOME, strictHostKeyChecking("yes"),
                knownHosts.toString());
        service.create(id, BYTE_CONTENT);
        assertThat(service.getBytes(id)).isEqualTo(BYTE_CONTENT);
        service.delete(id);
    }

    @Test
    public void testConstructor_WarnsWhenHostKeyCheckingIsDisabled() {
        final var logger = (Logger) LoggerFactory.getLogger(SftpFileStorageServiceImpl.class);
        final var appender = new ListAppender<ILoggingEvent>();
        appender.start();
        logger.addAppender(appender);
        logger.setLevel(Level.WARN);
        try {
            createService(KsuidFileStorageId::new, SFTP_HOME, strictHostKeyChecking("no"), null);
            createService(KsuidFileStorageId::new, SFTP_HOME, strictHostKeyChecking("yes"), "/tmp/known_hosts");
            assertThat(appender.list)
                    .singleElement()
                    .satisfies(event -> {
                        assertThat(event.getLevel()).isEqualTo(Level.WARN);
                        assertThat(event.getFormattedMessage()).contains("StrictHostKeyChecking=no");
                    });
        } finally {
            logger.setLevel(null);
            logger.detachAppender(appender);
        }
    }

    @Test
    public void testConstructor_RejectsNonPositiveConnectTimeout() {
        assertThatThrownBy(() -> new SftpFileStorageServiceImpl<>(KsuidFileStorageId::new, SFTP_HOST, 22, USERNAME,
                PASSWORD, null, null, SFTP_HOME, null, null, 0, false))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("connectTimeoutMillis must be > 0");
    }
}

package com.temesoft.fs.spring;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.temesoft.fs.FileStorageException;
import com.temesoft.fs.FileStorageId;
import com.temesoft.fs.FileStorageIdService;
import com.temesoft.fs.FileStorageService;
import com.temesoft.fs.S3FileStorageServiceImpl;
import com.temesoft.fs.FileStorageServiceWrapper;
import com.temesoft.fs.spring.FileStorageBeanRegistryConfiguration.FileStorageEndpoint;
import jakarta.annotation.PostConstruct;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.springframework.boot.actuate.endpoint.annotation.Endpoint;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import software.amazon.awssdk.services.s3.S3Client;

import java.io.IOException;
import java.nio.file.Files;
import java.util.UUID;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;

class FileStorageAutoConfigurationTest {

    private static final String KEY_1 = "V3dYQjZ2cWJ5QjVyR0t3Y0tVS2N6N0pqZGRxNzR2cVg=";
    private static final String KEY_2 = "MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY=";
    private static final String INSTANCE = "app.file-storage.instances.";
    private static final String ID_SERVICE = "com.temesoft.fs.spring.FileStorageAutoConfigurationTest$StringIdService";

    private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(FileStorageBeanRegistryConfiguration.class));

    private static String[] inMemory(final String key, final String qualifier) {
        return new String[]{
                INSTANCE + key + ".type=InMemory",
                INSTANCE + key + ".bean-qualifier=" + qualifier,
                INSTANCE + key + ".entity-class=java.lang.String",
                INSTANCE + key + ".id-service=" + ID_SERVICE
        };
    }

    @Test
    public void testAutoConfiguration_RegistersStoragesWithoutComponentScan() {
        contextRunner.withPropertyValues(inMemory("docs", "docsStorage")).run(context -> {
            assertThat(context).hasNotFailed();
            assertThat(context).hasSingleBean(FileStorageProperties.class);
            assertThat(context).hasSingleBean(FileStorageEndpoint.class);
            assertThat(context).getBean("docsStorage").isInstanceOf(FileStorageService.class);
        });
    }

    @Test
    public void testAutoConfiguration_IsListedInAutoConfigurationImports() throws IOException {
        try (final var imports = getClass().getResourceAsStream(
                "/META-INF/spring/org.springframework.boot.autoconfigure.AutoConfiguration.imports")) {
            assertThat(imports).isNotNull();
            assertThat(new String(imports.readAllBytes(), UTF_8))
                    .contains(FileStorageBeanRegistryConfiguration.class.getName());
        }
    }

    @Test
    public void testEndpoint_IdIsFilestorage() {
        assertThat(FileStorageBeanRegistryConfiguration.ENDPOINT_ID).isEqualTo("filestorage");
        assertThat(FileStorageEndpoint.class.getAnnotation(Endpoint.class).id()).isEqualTo("filestorage");
    }

    @Test
    public void testEndpoint_CanBeDisabled() {
        contextRunner.withPropertyValues(inMemory("docs", "docsStorage"))
                .withPropertyValues("app.file-storage.endpoint-enabled=false")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).doesNotHaveBean(FileStorageEndpoint.class);
                    assertThat(context).hasBean("docsStorage");
                });
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testDeleteAll_OnlyAllowedWhenConfigured() {
        contextRunner.withPropertyValues(inMemory("guarded", "guardedStorage"))
                .withPropertyValues(inMemory("open", "openStorage"))
                .withPropertyValues(INSTANCE + "open.allow-delete-all=true")
                .run(context -> {
                    final var guarded = (FileStorageService<String>) context.getBean("guardedStorage");
                    final var open = (FileStorageService<String>) context.getBean("openStorage");
                    guarded.create("a", new byte[]{1});
                    open.create("a", new byte[]{1});
                    assertThatThrownBy(guarded::deleteAll)
                            .isInstanceOf(FileStorageException.class)
                            .hasMessageStartingWith("deleteAll() is disabled for this storage");
                    open.deleteAll();
                    assertThat(guarded.exists("a")).isTrue();
                    assertThat(open.exists("a")).isFalse();
                });
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testEncryptionKeys_ReadFilesWrittenWithPreviousKey() throws IOException {
        final var root = Files.createTempDirectory("fs-keys").toString();
        contextRunner
                .withPropertyValues(system("old", "oldStorage", root))
                .withPropertyValues(
                        INSTANCE + "old.encryption.enabled=true",
                        INSTANCE + "old.encryption.key-id=k1",
                        INSTANCE + "old.encryption.base64-key=" + KEY_1)
                .withPropertyValues(system("new", "newStorage", root))
                .withPropertyValues(
                        INSTANCE + "new.encryption.enabled=true",
                        INSTANCE + "new.encryption.key-id=k2",
                        INSTANCE + "new.encryption.keys.k1=" + KEY_1,
                        INSTANCE + "new.encryption.keys.k2=" + KEY_2)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    final var oldStorage = (FileStorageService<String>) context.getBean("oldStorage");
                    final var newStorage = (FileStorageService<String>) context.getBean("newStorage");
                    final var oldId = UUID.randomUUID().toString();
                    final var newId = UUID.randomUUID().toString();
                    oldStorage.create(oldId, "old".getBytes(UTF_8));
                    newStorage.create(newId, "new".getBytes(UTF_8));
                    assertThat(newStorage.getBytes(oldId)).isEqualTo("old".getBytes(UTF_8));
                    assertThat(newStorage.getBytes(newId)).isEqualTo("new".getBytes(UTF_8));
                    assertThatThrownBy(() -> oldStorage.getBytes(newId)).isInstanceOf(RuntimeException.class);
                });
    }

    @Test
    public void testEncryptionKeys_KeyIdMustBeConfigured() {
        contextRunner.withPropertyValues(inMemory("docs", "docsStorage"))
                .withPropertyValues(
                        INSTANCE + "docs.encryption.enabled=true",
                        INSTANCE + "docs.encryption.key-id=missing",
                        INSTANCE + "docs.encryption.keys.other=" + KEY_1)
                .run(context -> assertThat(context).hasFailed().getFailure()
                        .hasMessage("Encryption key-id 'missing' is not one of the configured keys [other]"));
    }

    @Test
    public void testEncryptionKeys_AtLeastOneKeyIsRequired() {
        contextRunner.withPropertyValues(inMemory("docs", "docsStorage"))
                .withPropertyValues(INSTANCE + "docs.encryption.enabled=true")
                .run(context -> assertThat(context).hasFailed().getFailure()
                        .hasMessage("Encryption is enabled but no key is configured: set base64-key or keys.<key-id>"));
    }

    @Test
    public void testHdfs_RootPathIsRequired() {
        contextRunner.withPropertyValues(
                        INSTANCE + "docs.type=HDFS",
                        INSTANCE + "docs.bean-qualifier=docsStorage",
                        INSTANCE + "docs.entity-class=java.lang.String",
                        INSTANCE + "docs.id-service=" + ID_SERVICE)
                .run(context -> assertThat(context).hasFailed().getFailure()
                        .hasMessage("Missing configuration for HDFS root path: app.file-storage.instances.docs.hdfs.root-path"));
    }

    @Test
    public void testBackends_AreBuiltAfterTheirDependenciesAreFullyInitialized() {
        contextRunner.withUserConfiguration(S3ClientConfig.class)
                .withPropertyValues(
                        INSTANCE + "docs.type=S3",
                        INSTANCE + "docs.bean-qualifier=docsStorage",
                        INSTANCE + "docs.entity-class=java.lang.String",
                        INSTANCE + "docs.id-service=" + ID_SERVICE,
                        INSTANCE + "docs.s3.bucket-name=docs")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context.getBean(S3ClientDependency.class).isInitialized()).isTrue();
                    assertThat(FileStorageServiceWrapper.unwrap(context.getBean("docsStorage", FileStorageService.class)))
                            .isInstanceOf(S3FileStorageServiceImpl.class);
                });
    }

    @Test
    public void testStartup_LogsNoWarnings() {
        final var springLogger = (Logger) LoggerFactory.getLogger("org.springframework");
        final var previousLevel = springLogger.getLevel();
        final var appender = new ListAppender<ILoggingEvent>();
        appender.start();
        springLogger.addAppender(appender);
        springLogger.setLevel(Level.INFO);
        try {
            contextRunner.withUserConfiguration(S3ClientConfig.class)
                    .withPropertyValues(inMemory("docs", "docsStorage"))
                    .run(context -> assertThat(context).hasNotFailed());
            assertThat(appender.list)
                    .extracting(ILoggingEvent::getFormattedMessage)
                    .noneMatch(message -> message.contains("Cannot enhance @Configuration")
                            || message.contains("contains invalid characters")
                            || message.contains("not eligible for getting processed by all BeanPostProcessors"));
        } finally {
            springLogger.setLevel(previousLevel);
            springLogger.detachAppender(appender);
        }
    }

    private static String[] system(final String key, final String qualifier, final String root) {
        return new String[]{
                INSTANCE + key + ".type=System",
                INSTANCE + key + ".bean-qualifier=" + qualifier,
                INSTANCE + key + ".entity-class=java.lang.String",
                INSTANCE + key + ".id-service=" + ID_SERVICE,
                INSTANCE + key + ".system.root-location=" + root
        };
    }

    @Configuration(proxyBeanMethods = false)
    static class S3ClientConfig {

        @Bean
        S3ClientDependency s3ClientDependency() {
            return new S3ClientDependency();
        }

        @Bean
        S3Client s3Client(final S3ClientDependency dependency) {
            if (!dependency.isInitialized()) {
                throw new IllegalStateException("S3 client dependency was not initialized");
            }
            return mock(S3Client.class);
        }
    }

    static class S3ClientDependency {

        private boolean initialized;

        @PostConstruct
        void init() {
            initialized = true;
        }

        boolean isInitialized() {
            return initialized;
        }
    }

    public static class StringIdService implements FileStorageIdService<String> {
        @Override
        public FileStorageId<String> fromId(final String value) {
            return new FileStorageId<>(value) {
                @Override
                public String generatePath() {
                    return value();
                }
            };
        }
    }
}

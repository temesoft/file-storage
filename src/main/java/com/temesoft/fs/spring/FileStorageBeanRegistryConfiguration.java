package com.temesoft.fs.spring;

import com.azure.storage.blob.BlobContainerClient;
import com.google.cloud.storage.Storage;
import com.temesoft.fs.AesGcmChunkedFileStorageCryptor;
import com.temesoft.fs.AzureFileStorageServiceImpl;
import com.temesoft.fs.EncryptingFileStorageServiceWrapper;
import com.temesoft.fs.FileStorageCryptor;
import com.temesoft.fs.FileStorageIdService;
import com.temesoft.fs.FileStorageService;
import com.temesoft.fs.FileStorageServiceWrapper;
import com.temesoft.fs.GcsFileStorageServiceImpl;
import com.temesoft.fs.HdfsFileStorageServiceImpl;
import com.temesoft.fs.InMemoryFileStorageServiceImpl;
import com.temesoft.fs.LoggingFileStorageServiceWrapper;
import com.temesoft.fs.S3FileStorageServiceImpl;
import com.temesoft.fs.SftpFileStorageServiceImpl;
import com.temesoft.fs.SystemFileStorageServiceImpl;
import com.temesoft.fs.spring.FileStorageProperties.FileStorageOption;
import org.apache.hadoop.fs.FileSystem;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.BeansException;
import org.springframework.beans.factory.config.AutowireCapableBeanFactory;
import org.springframework.beans.factory.support.AutowireCandidateQualifier;
import org.springframework.beans.factory.support.BeanDefinitionRegistry;
import org.springframework.beans.factory.support.BeanDefinitionRegistryPostProcessor;
import org.springframework.beans.factory.support.GenericBeanDefinition;
import org.springframework.boot.actuate.endpoint.annotation.Endpoint;
import org.springframework.boot.actuate.endpoint.annotation.ReadOperation;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.context.properties.bind.Bindable;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.context.ApplicationContext;
import org.springframework.context.ApplicationContextAware;
import org.springframework.context.EnvironmentAware;
import org.springframework.core.env.Environment;
import org.springframework.stereotype.Component;
import software.amazon.awssdk.services.s3.S3Client;

import javax.crypto.SecretKey;
import java.lang.reflect.Constructor;
import java.lang.reflect.InvocationTargetException;
import java.nio.file.Path;
import java.util.AbstractMap;
import java.util.HashMap;
import java.util.Map;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import static com.temesoft.fs.FileStorageServiceWrapper.listWrappers;
import static com.temesoft.fs.spring.FileStorageProperties.PREFIX;
import static org.springframework.beans.factory.config.BeanDefinition.SCOPE_SINGLETON;
import static org.springframework.util.ObjectUtils.isEmpty;

/**
 * Auto-configuration setting up a bean registry approach to creating one or more beans {@link FileStorageService}
 * specified by configuration defined in {@link FileStorageProperties}.
 * Registers custom actuator endpoint describing file storage beans registered.
 * <p>
 * Configuration is checked when bean definitions are registered; the storage services themselves are built when their
 * beans are created, so beans they need (for example {@link S3Client}) are fully initialized first.
 */
@AutoConfiguration
@EnableConfigurationProperties(FileStorageProperties.class)
public class FileStorageBeanRegistryConfiguration implements BeanDefinitionRegistryPostProcessor, EnvironmentAware, ApplicationContextAware {

    private static final Logger LOGGER = LoggerFactory.getLogger(FileStorageBeanRegistryConfiguration.class);
    public static final String ENDPOINT_ID = "filestorage";
    private static final String USAGE_MESSAGE =
            "Processing file storage configuration '{}.instances.{}.*' into implementation '{}' setup " +
                    "for entity '{}' and id service '{}' as bean '{}'";
    private static final String GENERATING_MESSAGE = "Generating {} {} bean(s)";
    private static final String PROPERTY_NAME_PORTION = ".instances.%s.";
    private static final String INSTANCE_ATTRIBUTE = FileStorageBeanRegistryConfiguration.class.getName() + ".instance";

    private AutowireCapableBeanFactory beanFactory;

    private ApplicationContext context;
    private Environment environment;

    @Override
    public void setEnvironment(final Environment env) {
        this.environment = env;
    }

    @Override
    public void setApplicationContext(final ApplicationContext ctx) throws BeansException {
        this.context = ctx;
        this.beanFactory = ctx.getAutowireCapableBeanFactory();
    }

    /**
     * Registers custom actuator endpoint describing file storage beans registered.
     * Can be disabled using configuration property: `app.file-storage.endpoint-enabled=false`
     */
    @Component
    @ConditionalOnProperty(prefix = PREFIX, name = "endpoint-enabled", havingValue = "true", matchIfMissing = true)
    @Endpoint(id = FileStorageBeanRegistryConfiguration.ENDPOINT_ID)
    public static class FileStorageEndpoint implements ApplicationContextAware {

        private ApplicationContext context;

        @Override
        public void setApplicationContext(final ApplicationContext context) throws BeansException {
            this.context = context;
        }

        /**
         * Endpoint read operation, when enabled - accessible via /actuator/filestorage
         */
        @ReadOperation
        @SuppressWarnings("rawtypes")
        public Map<String, Object> viewRegisteredFileStorages() {
            return context.getBeansOfType(FileStorageService.class)
                    .entrySet()
                    .stream()
                    .map((Function<Map.Entry<String, FileStorageService>, Map.Entry<String, Object>>) entry -> {
                        final String serviceClassName = FileStorageServiceWrapper
                                .unwrap(entry.getValue())
                                .getClass()
                                .getName();
                        return new AbstractMap.SimpleEntry<>(
                                entry.getKey(),
                                Map.of(
                                        "description", entry.getValue().getStorageDescription(),
                                        "storageService", serviceClassName,
                                        "idService", entry.getValue().getFileStorageIdService().getClass().getName(),
                                        "wrapperLayers", listWrappers(entry.getValue())
                                )
                        );
                    }).collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
        }
    }

    @Override
    public void postProcessBeanDefinitionRegistry(final BeanDefinitionRegistry registry) throws BeansException {
        final FileStorageProperties fileStorageProperties = Binder.get(environment)
                .bind(PREFIX, Bindable.of(FileStorageProperties.class))
                .orElse(new FileStorageProperties());
        if (isEmpty(fileStorageProperties.getInstances())) {
            return;
        }
        postProcessInstancesToBeans(registry, fileStorageProperties);
    }

    /**
     * Method for file storage bean creation from configuration provided in {@link FileStorageProperties}.
     * Instances already registered by this configuration (for example when it is both auto-configured and imported)
     * are skipped.
     */
    protected void postProcessInstancesToBeans(final BeanDefinitionRegistry registry,
                                               final FileStorageProperties fileStorageProperties) {
        LOGGER.info(
                GENERATING_MESSAGE,
                fileStorageProperties.getInstances().size(),
                FileStorageService.class.getSimpleName()
        );
        fileStorageProperties.getInstances().forEach((key, config) -> {
            final GenericBeanDefinition beanDefinition = new GenericBeanDefinition();
            beanDefinition.setScope(SCOPE_SINGLETON);
            try {
                if (config.getType() == null) {
                    throw new IllegalStateException("Missing configuration for storage type: " +
                            PREFIX + PROPERTY_NAME_PORTION.formatted(key) + "type");
                } else if (isEmpty(config.getEntityClass())) {
                    throw new IllegalStateException("Missing configuration for entity class: " +
                            PREFIX + PROPERTY_NAME_PORTION.formatted(key) + "entity-class");
                } else if (isEmpty(config.getIdService())) {
                    throw new IllegalStateException("Missing configuration for id service: " +
                            PREFIX + PROPERTY_NAME_PORTION.formatted(key) + "id-service");
                } else if (isEmpty(config.getBeanQualifier())) {
                    throw new IllegalStateException("Missing configuration for bean qualifier: " +
                            PREFIX + PROPERTY_NAME_PORTION.formatted(key) + "bean-qualifier");
                }
                if (registry.containsBeanDefinition(config.getBeanQualifier())
                        && key.equals(registry.getBeanDefinition(config.getBeanQualifier()).getAttribute(INSTANCE_ATTRIBUTE))) {
                    return;
                }
                final Class<?> idService = Class.forName(config.getIdService());
                final Class<?> entityClass = Class.forName(config.getEntityClass());

                if (config.getType() == FileStorageOption.InMemory) {
                    createFileStorageServiceInMemory(beanDefinition, idService, config);
                } else if (config.getType() == FileStorageOption.System) {
                    createFileStorageServiceSystem(beanDefinition, idService, config, key);
                } else if (config.getType() == FileStorageOption.Sftp) {
                    createFileStorageServiceSftp(beanDefinition, idService, config, key);
                } else if (config.getType() == FileStorageOption.S3) {
                    createFileStorageServiceS3(beanDefinition, idService, config, key);
                } else if (config.getType() == FileStorageOption.GCS) {
                    createFileStorageServiceGcs(beanDefinition, idService, config, key);
                } else if (config.getType() == FileStorageOption.Azure) {
                    createFileStorageServiceAzure(beanDefinition, idService, config);
                } else if (config.getType() == FileStorageOption.HDFS) {
                    createFileStorageServiceHdfs(beanDefinition, idService, config, key);
                } else {
                    throw new IllegalStateException("Not configured to create storage of this type: " + config.getType());
                }

                LOGGER.debug(USAGE_MESSAGE,
                        PREFIX,
                        key,
                        beanDefinition.getBeanClass().getSimpleName(),
                        entityClass.getSimpleName(),
                        idService.getSimpleName(),
                        config.getBeanQualifier()
                );

                beanDefinition.setAttribute(INSTANCE_ATTRIBUTE, key);
                beanDefinition.addQualifier(new AutowireCandidateQualifier(config.getBeanQualifier()));
                registry.registerBeanDefinition(config.getBeanQualifier(), beanDefinition);
            } catch (InstantiationException | IllegalAccessException | InvocationTargetException |
                     NoSuchMethodException | ClassNotFoundException e) {
                throw new RuntimeException(e);
            }
        });
    }

    /**
     * Builds the cryptor for an instance when encryption is enabled, checking the encryption settings.
     * <p>
     * Keys come from {@code encryption.keys.<keyId>} and from {@code encryption.base64-key} (stored under
     * {@code encryption.key-id}). New files are encrypted with the key named by {@code encryption.key-id}; every
     * configured key can decrypt.
     *
     * @param props The storage configuration containing encryption settings
     * @return the cryptor, or null when encryption is disabled
     * @throws IllegalArgumentException if the algorithm is unsupported, no key is configured, the key id is not one
     *                                  of the configured keys, or chunk size is invalid
     */
    private FileStorageCryptor buildCryptor(final FileStorageProperties.FileStorageConfig props) {
        final FileStorageProperties.EncryptionProperties encryption = props.getEncryption();
        if (encryption == null || !encryption.isEnabled()) {
            return null;
        }

        final String algorithm = encryption.getAlgorithm();
        if (!"AES_GCM_CHUNKED".equalsIgnoreCase(algorithm)) {
            throw new IllegalArgumentException("Unsupported encryption algorithm: " + algorithm);
        }
        if (encryption.getChunkSize() <= 0) {
            throw new IllegalArgumentException("Encryption chunkSize must be > 0");
        }

        final Map<String, SecretKey> keys = new HashMap<>();
        if (encryption.getKeys() != null) {
            encryption.getKeys().forEach((keyId, base64Key) ->
                    keys.put(keyId, AesGcmChunkedFileStorageCryptor.decodeAesKey(base64Key)));
        }
        if (!isEmpty(encryption.getBase64Key())) {
            keys.putIfAbsent(encryption.getKeyId(), AesGcmChunkedFileStorageCryptor.decodeAesKey(encryption.getBase64Key()));
        }
        if (keys.isEmpty()) {
            throw new IllegalArgumentException("Encryption is enabled but no key is configured: set base64-key or keys.<key-id>");
        }
        if (!keys.containsKey(encryption.getKeyId())) {
            throw new IllegalArgumentException("Encryption key-id '" + encryption.getKeyId()
                    + "' is not one of the configured keys " + keys.keySet());
        }
        return new AesGcmChunkedFileStorageCryptor(encryption.getKeyId(), keys);
    }

    /**
     * Generates file storage service for InMemory based on provided config and idService
     */
    private void createFileStorageServiceInMemory(final GenericBeanDefinition beanDefinition,
                                                  final Class<?> idService,
                                                  final FileStorageProperties.FileStorageConfig config) throws NoSuchMethodException, InvocationTargetException, InstantiationException, IllegalAccessException {
        beanDefinition.setBeanClass(InMemoryFileStorageServiceImpl.class);
        final FileStorageIdService<?> ids = newIdService(idService);
        setInstanceSupplier(beanDefinition, config, () -> new InMemoryFileStorageServiceImpl<>(ids, config.isAllowDeleteAll()));
    }

    /**
     * Generates file storage service for System based on provided config and idService
     */
    protected void createFileStorageServiceSystem(final GenericBeanDefinition beanDefinition,
                                                  final Class<?> idService,
                                                  final FileStorageProperties.FileStorageConfig config,
                                                  final String key) throws NoSuchMethodException, InvocationTargetException, InstantiationException, IllegalAccessException {
        if (isEmpty(config.getSystem().getRootLocation())) {
            throw new IllegalStateException("Missing configuration for system root location: " +
                    PREFIX + PROPERTY_NAME_PORTION.formatted(key) + "system.root-location");
        }
        beanDefinition.setBeanClass(SystemFileStorageServiceImpl.class);
        final FileStorageIdService<?> ids = newIdService(idService);
        setInstanceSupplier(beanDefinition, config, () -> new SystemFileStorageServiceImpl<>(
                ids,
                Path.of(config.getSystem().getRootLocation()),
                config.isAllowDeleteAll()
        ));
    }

    /**
     * Generates file storage service for SFTP based on provided config and idService
     */
    protected void createFileStorageServiceSftp(final GenericBeanDefinition beanDefinition,
                                                final Class<?> idService,
                                                final FileStorageProperties.FileStorageConfig config,
                                                final String key) throws NoSuchMethodException, InvocationTargetException, InstantiationException, IllegalAccessException {
        final FileStorageProperties.SftpFileStorageProperties sftp = config.getSftp();
        if (isEmpty(sftp.getRemoteHost())) {
            throw new IllegalStateException("Missing configuration for sftp remote host: " +
                    PREFIX + PROPERTY_NAME_PORTION.formatted(key) + "sftp.remote-host");
        } else if (sftp.getRemotePort() <= 0) {
            throw new IllegalStateException("Missing configuration for sftp remote port: " +
                    PREFIX + PROPERTY_NAME_PORTION.formatted(key) + "sftp.remote-port");
        } else if (isEmpty(sftp.getUsername())) {
            throw new IllegalStateException("Missing configuration for sftp username: " +
                    PREFIX + PROPERTY_NAME_PORTION.formatted(key) + "sftp.username");
        } else if (isEmpty(sftp.getPassword()) && isEmpty(sftp.getPrivateKeyPath())) {
            throw new IllegalStateException("Missing configuration for sftp password or private key: " +
                    PREFIX + PROPERTY_NAME_PORTION.formatted(key) + "sftp.password/private-key-path");
        } else if (isEmpty(sftp.getRootDirectory())) {
            throw new IllegalStateException("Missing configuration for sftp root directory: " +
                    PREFIX + PROPERTY_NAME_PORTION.formatted(key) + "sftp.root-directory");
        } else if (sftp.getConnectTimeout() == null || sftp.getConnectTimeout().isNegative()
                || sftp.getConnectTimeout().isZero() || sftp.getConnectTimeout().toMillis() > Integer.MAX_VALUE) {
            throw new IllegalStateException("Invalid configuration for sftp connect timeout: " +
                    PREFIX + PROPERTY_NAME_PORTION.formatted(key) + "sftp.connect-timeout");
        }
        beanDefinition.setBeanClass(SftpFileStorageServiceImpl.class);
        final FileStorageIdService<?> ids = newIdService(idService);
        setInstanceSupplier(beanDefinition, config, () -> new SftpFileStorageServiceImpl<>(
                ids,
                sftp.getRemoteHost(),
                sftp.getRemotePort(),
                sftp.getUsername(),
                sftp.getPassword(),
                sftp.getPrivateKeyPath(),
                sftp.getPassphrase(),
                sftp.getRootDirectory(),
                sftp.getConfigProperties(),
                sftp.getKnownHostsPath(),
                (int) sftp.getConnectTimeout().toMillis(),
                config.isAllowDeleteAll()
        ));
    }

    /**
     * Generates file storage service for S3 based on provided config and idService
     */
    protected void createFileStorageServiceS3(final GenericBeanDefinition beanDefinition,
                                              final Class<?> idService,
                                              final FileStorageProperties.FileStorageConfig config,
                                              final String key) throws NoSuchMethodException, InvocationTargetException, InstantiationException, IllegalAccessException {
        if (isEmpty(config.getS3().getBucketName())) {
            throw new IllegalStateException("Missing configuration for S3 bucket name: " +
                    PREFIX + PROPERTY_NAME_PORTION.formatted(key) + "s3.bucket-name");
        }
        beanDefinition.setBeanClass(S3FileStorageServiceImpl.class);
        final FileStorageIdService<?> ids = newIdService(idService);
        setInstanceSupplier(beanDefinition, config, () -> new S3FileStorageServiceImpl<>(
                ids,
                context.getBean(S3Client.class),
                config.getS3().getBucketName(),
                config.isAllowDeleteAll()
        ));
    }

    /**
     * Generates file storage service for GCS based on provided config and idService
     */
    protected void createFileStorageServiceGcs(final GenericBeanDefinition beanDefinition,
                                               final Class<?> idService,
                                               final FileStorageProperties.FileStorageConfig config,
                                               final String key) throws NoSuchMethodException, InvocationTargetException, InstantiationException, IllegalAccessException {
        if (isEmpty(config.getGcs().getBucketName())) {
            throw new IllegalStateException("Missing configuration for GCS bucket name: " +
                    PREFIX + PROPERTY_NAME_PORTION.formatted(key) + "gcs.bucket-name");
        }
        beanDefinition.setBeanClass(GcsFileStorageServiceImpl.class);
        final FileStorageIdService<?> ids = newIdService(idService);
        setInstanceSupplier(beanDefinition, config, () -> new GcsFileStorageServiceImpl<>(
                ids,
                context.getBean(Storage.class),
                config.getGcs().getBucketName(),
                config.isAllowDeleteAll()
        ));
    }

    /**
     * Generates file storage service for Azure based on provided config and idService
     */
    private void createFileStorageServiceAzure(final GenericBeanDefinition beanDefinition,
                                               final Class<?> idService,
                                               final FileStorageProperties.FileStorageConfig config) throws NoSuchMethodException, InvocationTargetException, InstantiationException, IllegalAccessException {
        beanDefinition.setBeanClass(AzureFileStorageServiceImpl.class);
        final FileStorageIdService<?> ids = newIdService(idService);
        setInstanceSupplier(beanDefinition, config, () -> new AzureFileStorageServiceImpl<>(
                ids,
                context.getBean(BlobContainerClient.class),
                config.isAllowDeleteAll()
        ));
    }

    /**
     * Generates file storage service for HDFS based on provided config and idService
     */
    protected void createFileStorageServiceHdfs(final GenericBeanDefinition beanDefinition,
                                                final Class<?> idService,
                                                final FileStorageProperties.FileStorageConfig config,
                                                final String key) throws NoSuchMethodException, InvocationTargetException, InstantiationException, IllegalAccessException {
        if (isEmpty(config.getHdfs().getRootPath())) {
            throw new IllegalStateException("Missing configuration for HDFS root path: " +
                    PREFIX + PROPERTY_NAME_PORTION.formatted(key) + "hdfs.root-path");
        }
        beanDefinition.setBeanClass(HdfsFileStorageServiceImpl.class);
        final FileStorageIdService<?> ids = newIdService(idService);
        setInstanceSupplier(beanDefinition, config, () -> new HdfsFileStorageServiceImpl<>(
                ids,
                context.getBean(FileSystem.class),
                config.getHdfs().getRootPath(),
                config.isAllowDeleteAll()
        ));
    }

    private static FileStorageIdService<?> newIdService(final Class<?> idService) throws NoSuchMethodException, InvocationTargetException, InstantiationException, IllegalAccessException {
        return (FileStorageIdService<?>) idService.getDeclaredConstructor().newInstance();
    }

    /**
     * Checks the encryption settings now and builds the service and its wrappers when the bean is created
     */
    private void setInstanceSupplier(final GenericBeanDefinition beanDefinition,
                                     final FileStorageProperties.FileStorageConfig config,
                                     final Supplier<FileStorageService<?>> serviceSupplier) {
        final FileStorageCryptor cryptor = buildCryptor(config);
        beanDefinition.setInstanceSupplier(() -> wrap(serviceSupplier.get(), cryptor, config));
    }

    /**
     * Wraps a {@link FileStorageService} with additional layers of functionality based on configuration.
     * This method applies encryption (if configured), logging, and any custom wrappers specified
     * in the storage configuration. Custom wrappers must provide a constructor that accepts
     * a single {@code FileStorageService} argument.
     *
     * @param srv     The base {@code FileStorageService} to be wrapped.
     * @param cryptor The cryptor when encryption is enabled, otherwise null.
     * @param config  The configuration containing custom wrapper class names.
     * @return A decorated {@code FileStorageService} with all requested layers applied.
     * @throws RuntimeException if a custom wrapper class cannot be instantiated or found.
     */
    @SuppressWarnings({"rawtypes", "unchecked"})
    private FileStorageService<?> wrap(final FileStorageService<?> srv,
                                       final FileStorageCryptor cryptor,
                                       final FileStorageProperties.FileStorageConfig config) {
        FileStorageService<?> decoratedSrv = srv;
        if (cryptor != null) {
            decoratedSrv = new EncryptingFileStorageServiceWrapper(srv, cryptor, config.getEncryption().getChunkSize());
        }
        decoratedSrv = new LoggingFileStorageServiceWrapper<>(decoratedSrv);
        if (config.getCustomWrappers() != null) {
            for (final String className : config.getCustomWrappers()) {
                try {
                    final Class<?> clazz = Class.forName(className);
                    final Constructor<?> constructor = clazz.getConstructor(FileStorageService.class);
                    decoratedSrv = (FileStorageService<?>) constructor.newInstance(decoratedSrv);
                    beanFactory.autowireBean(decoratedSrv);
                    beanFactory.initializeBean(decoratedSrv, className);
                } catch (ReflectiveOperationException e) {
                    throw new RuntimeException("Failed to instantiate custom wrapper: " + className, e);
                }
            }
        }
        return decoratedSrv;
    }
}

# Changes

### Version 1.14.0 (2026-12-07)
- Spring configuration is now a real Spring Boot auto-configuration (`AutoConfiguration.imports`): no component scan or `@Import` needed; `FileStorageProperties` is registered by it
- Storage beans are built lazily as normal beans, so their dependencies (`S3Client`, `Storage`, ...) are fully initialized first; no more early-init start-up warnings
- Configuration is still validated at start-up, including encryption keys and the new required HDFS root path
- Registering the same configuration twice (auto-configuration plus `@Import`) no longer creates duplicate beans
- Actuator endpoint id renamed from `file-storage` to `filestorage` (`/actuator/filestorage`); invalid id warning removed
- `deleteAll()` is disabled by default: enable it with the new `allowDeleteAll` constructor argument or `allow-delete-all=true`
- `deleteAll()` deletes files only and keeps the root directory, S3/GCS bucket or Azure container (GCS used to delete the bucket)
- HDFS: root path is now required (absolute, not `/`) via constructor or `hdfs.root-path`; files and `deleteAll()` stay under it
- Filesystem, HDFS and SFTP reject generated paths that are absolute or contain empty, `.` or `..` segments
- Range reads: a range ending past the end of the file is clamped, an empty range returns no bytes, a range starting at or past the end throws; invalid ranges throw `FileStorageException`
- S3 range reads use one HEAD request and close the response stream; full reads close their stream too
- `create(id, inputStream, size)` always closes the stream, and filesystem, HDFS and SFTP remove a partly written file when the stream fails
- In-memory storage stores and returns copies of byte arrays
- GCS `exists()` returns false for a missing file instead of failing
- SFTP: SSH session is closed after each call (it used to leak a session and thread per call)
- SFTP: files are stored under the configured root directory instead of the login directory
- SFTP: new `known-hosts-path` and `connect-timeout` (default 30s) settings, and a start-up warning when `StrictHostKeyChecking=no`
- SFTP: range reads fetch only the requested bytes, and range errors use the same message as the other backends
- Encryption: `create(id, inputStream, size)` encrypts chunk by chunk instead of loading the whole file into memory
- Encryption: reads reject files that are truncated, have trailing data, have an inconsistent header or are not encrypted
- Encryption: `encryption.keys.<key-id>` map for key rotation; `key-id` picks the key for new files
- Documented that `create()` checks then writes and is not safe for concurrent writers of the same id
- Replaced Guava and Apache Commons code in the library with plain JDK code; `slf4j-api` is now a declared dependency
- Built against Spring Boot 3.5 and tested against Spring Boot 4.2 (`-Pboot4` profile, also run in CI)
- Dependency upgrades: Spring Boot 3.5.16, AWS SDK S3 2.59.16, Google Cloud Storage 2.79.0, JSch 2.28.8, KSUID 1.1.6, Jackson 2.23.0
- CI: `actions/checkout` and `actions/setup-java` upgraded to v4 (v3 runs on a retired runtime)
- Test and build upgrades: JUnit Jupiter 6.1.3, Mockito 5.25.0, commons-lang3 3.22.0, micrometer-observation-test 1.18.0, Surefire 3.6.1, compiler plugin 3.16.0, JaCoCo 0.8.16, central-publishing plugin 0.12.0

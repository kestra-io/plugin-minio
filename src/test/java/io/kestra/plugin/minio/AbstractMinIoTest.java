package io.kestra.plugin.minio;

import java.io.*;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.util.Objects;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.shaded.com.google.common.collect.ImmutableMap;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.Task;
import io.kestra.core.runners.RunContext;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.storages.StorageInterface;
import io.kestra.core.tenant.TenantService;
import io.kestra.core.utils.IdUtils;
import io.kestra.core.utils.TestsUtils;

import jakarta.inject.Inject;

@KestraTest
@Testcontainers
public class AbstractMinIoTest {
    public static String VERSITY_IMAGE = "versity/versitygw:latest";

    protected static VersityContainer minIOContainer;

    @BeforeAll
    static void startMinIo() {

        DockerImageName versityImage = DockerImageName.parse(VERSITY_IMAGE);

        minIOContainer = new VersityContainer(versityImage)
            .withUserName("testuser")
            .withPassword("testpassword");

        minIOContainer.start();
    }

    @AfterAll
    static void stopMinIo() {
        if (minIOContainer != null) {
            minIOContainer.stop();
        }
    }

    /**
     * A Versity gateway serving HTTPS with the certificates in {@code src/test/resources/mtls}. Its server certificate
     * is signed by {@code ca-cert.pem}, so a client only trusts it when that CA is passed as {@code caPem}.
     */
    protected static VersityContainer tlsContainer() {
        return new VersityContainer(DockerImageName.parse(VERSITY_IMAGE))
            .withUserName("testuser")
            .withPassword("testpassword")
            .withCopyToContainer(
                MountableFile.forHostPath("src/test/resources/mtls"),
                "/root/.minio/certs"
            )
            .withCommand(
                "--access", "testuser",
                "--secret", "testpassword",
                "--port", ":9000",
                "--cert", "/root/.minio/certs/server-cert.pem",
                "--key", "/root/.minio/certs/server-key.pem",
                "--region", "us-east-2",
                "posix", "/data",
                "--quiet"
            )
            .waitingFor(Wait.forListeningPort())
            .withExposedPorts(9000);
    }

    @Inject
    protected final String BUCKET = IdUtils.create().toLowerCase();

    @Inject
    protected RunContextFactory runContextFactory;

    @Inject
    protected StorageInterface storageInterface;

    protected static File file() throws URISyntaxException {
        return new File(
            Objects.requireNonNull(
                AbstractMinIoTest.class.getClassLoader()
                    .getResource("application.yml")
            )
                .toURI()
        );
    }

    protected String createBucket() throws Exception {
        return this.createBucket(this.BUCKET);
    }

    protected String createBucket(String bucket) throws Exception {
        CreateBucket createBucket = CreateBucket.builder()
            .id(AllTest.class.getSimpleName())
            .type(CreateBucket.class.getName())
            .endpoint(Property.ofValue(minIOContainer.getS3URL()))
            .accessKeyId(Property.ofValue(minIOContainer.getUserName()))
            .secretKeyId(Property.ofValue(minIOContainer.getPassword()))
            .bucket(Property.ofValue(bucket))
            .region(Property.ofValue(minIOContainer.getRegion()))
            .build();

        CreateBucket.Output createOutput = createBucket.run(runContext(createBucket));

        return createOutput.getBucket();
    }

    protected String upload(String dir) throws Exception {
        return upload(dir, this.BUCKET);
    }

    protected URI storagePut(String path) throws URISyntaxException, IOException {
        return storageInterface.put(
            TenantService.MAIN_TENANT,
            null,
            new URI("/" + (path != null ? path : IdUtils.create())),
            new FileInputStream(file())
        );
    }

    protected String upload(String dir, String bucket) throws Exception {
        String out = IdUtils.create();
        URI source = storagePut(null);

        Upload upload = Upload.builder()
            .id(AllTest.class.getSimpleName())
            .type(Upload.class.getName())
            .endpoint(Property.ofValue(minIOContainer.getS3URL()))
            .accessKeyId(Property.ofValue(minIOContainer.getUserName()))
            .secretKeyId(Property.ofValue(minIOContainer.getPassword()))
            .bucket(Property.ofValue(bucket))
            .region(Property.ofValue(minIOContainer.getRegion()))
            .from(source.toString())
            .key(Property.ofValue(dir + "/" + out + ".yml"))
            .build();

        Upload.Output output = upload.run(runContext(upload));

        return output.getKey();
    }

    protected String update(String key, String bucket) throws Exception {
        String content = "updated file: " + IdUtils.create();
        InputStream input = new ByteArrayInputStream(content.getBytes(StandardCharsets.UTF_8));

        URI source = storageInterface.put(
            TenantService.MAIN_TENANT,
            null,
            new URI("/" + IdUtils.create()),
            input
        );

        var upload = Upload.builder()
            .id(AllTest.class.getSimpleName())
            .type(Upload.class.getName())
            .bucket(Property.ofValue(bucket))
            .endpoint(Property.ofValue(minIOContainer.getS3URL()))
            .accessKeyId(Property.ofValue(minIOContainer.getUserName()))
            .secretKeyId(Property.ofValue(minIOContainer.getPassword()))
            .region(Property.ofValue(minIOContainer.getRegion()))
            .from(source.toString())
            .key(Property.ofValue(key))
            .build();

        System.out.println("Uploading new version from URI: " + source);

        upload.run(runContext(upload));

        return key;
    }

    protected List.ListBuilder<?, ?> list() {
        return List.builder()
            .id(ListTest.class.getSimpleName())
            .type(List.class.getName())
            .endpoint(Property.ofValue(minIOContainer.getS3URL()))
            .accessKeyId(Property.ofValue(minIOContainer.getUserName()))
            .secretKeyId(Property.ofValue(minIOContainer.getPassword()))
            .bucket(Property.ofValue(this.BUCKET))
            .region(Property.ofValue(minIOContainer.getRegion()))
            .includeVersions(Property.ofValue(true));
    }

    protected RunContext runContext(Task task) {
        return TestsUtils.mockRunContext(
            this.runContextFactory,
            task,
            ImmutableMap.of()
        );
    }

}

package io.kestra.plugin.minio;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import io.kestra.core.http.client.configurations.SslOptions;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.triggers.StatefulTriggerInterface;
import io.kestra.core.utils.IdUtils;
import io.kestra.core.utils.TestsUtils;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;

// inner tasks must inherit the connection's TLS settings, see #181
class TlsActionsTest extends AbstractMinIoTest {
    private static String caPem;
    private static VersityContainer tlsContainer;
    private static String endpoint;

    @BeforeAll
    static void startTlsContainer() throws Exception {
        caPem = Files.readString(Path.of("src/test/resources/mtls/ca-cert.pem"));
        tlsContainer = tlsContainer();
        tlsContainer.start();
        endpoint = "https://localhost:%d".formatted(tlsContainer.getMappedPort(9000));
    }

    @AfterAll
    static void stopTlsContainer() {
        if (tlsContainer != null) {
            tlsContainer.stop();
        }
    }

    @Test
    void downloadsWithDeleteAction() throws Exception {
        var bucket = tlsBucket();
        tlsUpload(bucket, "tasks/a.yml");
        tlsUpload(bucket, "tasks/b.yml");

        var task = Downloads.builder()
            .id(IdUtils.create())
            .type(Downloads.class.getName())
            .endpoint(Property.ofValue(endpoint))
            .accessKeyId(Property.ofValue(tlsContainer.getUserName()))
            .secretKeyId(Property.ofValue(tlsContainer.getPassword()))
            .region(Property.ofValue(tlsContainer.getRegion()))
            .caPem(Property.ofValue(caPem))
            .bucket(Property.ofValue(bucket))
            .action(Property.ofValue(Downloads.Action.DELETE))
            .build();

        var output = task.run(runContext(task));

        assertThat(output.getObjects().size(), is(2));
        assertThat(output.getOutputFiles().size(), is(2));
        assertThat(tlsCount(bucket, "tasks/"), is(0));
    }

    @Test
    void downloadsWithMoveAction() throws Exception {
        var bucket = tlsBucket();
        tlsUpload(bucket, "from/a.yml");
        tlsUpload(bucket, "from/b.yml");

        var task = Downloads.builder()
            .id(IdUtils.create())
            .type(Downloads.class.getName())
            .endpoint(Property.ofValue(endpoint))
            .accessKeyId(Property.ofValue(tlsContainer.getUserName()))
            .secretKeyId(Property.ofValue(tlsContainer.getPassword()))
            .region(Property.ofValue(tlsContainer.getRegion()))
            .caPem(Property.ofValue(caPem))
            .bucket(Property.ofValue(bucket))
            .prefix(Property.ofValue("from/"))
            .action(Property.ofValue(Downloads.Action.MOVE))
            .moveTo(Copy.CopyObject.builder().key(Property.ofValue("to")).build())
            .build();

        var output = task.run(runContext(task));

        assertThat(output.getObjects().size(), is(2));
        assertThat(tlsCount(bucket, "from/"), is(0));
        assertThat(tlsCount(bucket, "to/"), is(2));
    }

    @Test
    void downloadsWithMoveActionTrustedThroughSsl() throws Exception {
        var bucket = tlsBucket();
        tlsUpload(bucket, "from/a.yml");
        tlsUpload(bucket, "from/b.yml");

        var task = Downloads.builder()
            .id(IdUtils.create())
            .type(Downloads.class.getName())
            .endpoint(Property.ofValue(endpoint))
            .accessKeyId(Property.ofValue(tlsContainer.getUserName()))
            .secretKeyId(Property.ofValue(tlsContainer.getPassword()))
            .region(Property.ofValue(tlsContainer.getRegion()))
            .ssl(SslOptions.builder().insecureTrustAllCertificates(Property.ofValue(true)).build())
            .bucket(Property.ofValue(bucket))
            .prefix(Property.ofValue("from/"))
            .action(Property.ofValue(Downloads.Action.MOVE))
            .moveTo(Copy.CopyObject.builder().key(Property.ofValue("to")).build())
            .build();

        var output = task.run(runContext(task));

        assertThat(output.getObjects().size(), is(2));
        assertThat(tlsCount(bucket, "from/"), is(0));
        assertThat(tlsCount(bucket, "to/"), is(2));
    }

    @Test
    void triggerWithDeleteAction() throws Exception {
        var bucket = tlsBucket();
        tlsUpload(bucket, "trigger/a.yml");
        tlsUpload(bucket, "trigger/b.yml");

        var trigger = tlsTrigger(bucket, Downloads.Action.DELETE).build();

        var context = TestsUtils.mockTrigger(runContextFactory, trigger);
        var execution = trigger.evaluate(context.getKey(), context.getValue());

        assertThat(execution.isPresent(), is(true));
        assertThat(((java.util.List<?>) execution.get().getTrigger().getVariables().get("objects")).size(), is(2));
        assertThat(tlsCount(bucket, "trigger/"), is(0));
    }

    @Test
    void triggerWithMoveAction() throws Exception {
        var bucket = tlsBucket();
        tlsUpload(bucket, "trigger/a.yml");

        var trigger = tlsTrigger(bucket, Downloads.Action.MOVE)
            .moveTo(Copy.CopyObject.builder().key(Property.ofValue("archive")).build())
            .build();

        var context = TestsUtils.mockTrigger(runContextFactory, trigger);
        var execution = trigger.evaluate(context.getKey(), context.getValue());

        assertThat(execution.isPresent(), is(true));
        assertThat(tlsCount(bucket, "trigger/"), is(0));
        assertThat(tlsCount(bucket, "archive/"), is(1));
    }

    @Test
    void copyWithDelete() throws Exception {
        var bucket = tlsBucket();
        tlsUpload(bucket, "source.yml");

        var task = Copy.builder()
            .id(IdUtils.create())
            .type(Copy.class.getName())
            .endpoint(Property.ofValue(endpoint))
            .accessKeyId(Property.ofValue(tlsContainer.getUserName()))
            .secretKeyId(Property.ofValue(tlsContainer.getPassword()))
            .region(Property.ofValue(tlsContainer.getRegion()))
            .caPem(Property.ofValue(caPem))
            .from(
                Copy.CopyObjectFrom.builder()
                    .bucket(Property.ofValue(bucket))
                    .key(Property.ofValue("source.yml"))
                    .build()
            )
            .to(Copy.CopyObject.builder().key(Property.ofValue("copied.yml")).build())
            .delete(Property.ofValue(true))
            .build();

        var output = task.run(runContext(task));

        assertThat(output.getKey(), is("copied.yml"));
        assertThat(tlsCount(bucket, "source.yml"), is(0));
        assertThat(tlsCount(bucket, "copied.yml"), is(1));
    }

    private Trigger.TriggerBuilder<?, ?> tlsTrigger(String bucket, Downloads.Action action) {
        return Trigger.builder()
            .id("minio-" + IdUtils.create())
            .type(Trigger.class.getName())
            .endpoint(Property.ofValue(endpoint))
            .accessKeyId(Property.ofValue(tlsContainer.getUserName()))
            .secretKeyId(Property.ofValue(tlsContainer.getPassword()))
            .region(Property.ofValue(tlsContainer.getRegion()))
            .caPem(Property.ofValue(caPem))
            .bucket(Property.ofValue(bucket))
            .prefix(Property.ofValue("trigger/"))
            .on(Property.ofValue(StatefulTriggerInterface.On.CREATE))
            .action(Property.ofValue(action))
            .interval(Duration.ofSeconds(10));
    }

    private String tlsBucket() throws Exception {
        var task = CreateBucket.builder()
            .id(IdUtils.create())
            .type(CreateBucket.class.getName())
            .endpoint(Property.ofValue(endpoint))
            .accessKeyId(Property.ofValue(tlsContainer.getUserName()))
            .secretKeyId(Property.ofValue(tlsContainer.getPassword()))
            .region(Property.ofValue(tlsContainer.getRegion()))
            .caPem(Property.ofValue(caPem))
            .bucket(Property.ofValue(IdUtils.create().toLowerCase()))
            .build();

        return task.run(runContext(task)).getBucket();
    }

    private void tlsUpload(String bucket, String key) throws Exception {
        var task = Upload.builder()
            .id(IdUtils.create())
            .type(Upload.class.getName())
            .endpoint(Property.ofValue(endpoint))
            .accessKeyId(Property.ofValue(tlsContainer.getUserName()))
            .secretKeyId(Property.ofValue(tlsContainer.getPassword()))
            .region(Property.ofValue(tlsContainer.getRegion()))
            .caPem(Property.ofValue(caPem))
            .bucket(Property.ofValue(bucket))
            .from(storagePut(null).toString())
            .key(Property.ofValue(key))
            .build();

        task.run(runContext(task));
    }

    private int tlsCount(String bucket, String prefix) throws Exception {
        var task = List.builder()
            .id(IdUtils.create())
            .type(List.class.getName())
            .endpoint(Property.ofValue(endpoint))
            .accessKeyId(Property.ofValue(tlsContainer.getUserName()))
            .secretKeyId(Property.ofValue(tlsContainer.getPassword()))
            .region(Property.ofValue(tlsContainer.getRegion()))
            .caPem(Property.ofValue(caPem))
            .bucket(Property.ofValue(bucket))
            .prefix(Property.ofValue(prefix))
            .build();

        return task.run(runContext(task)).getObjects().size();
    }
}

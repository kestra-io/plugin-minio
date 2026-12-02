package io.kestra.plugin.minio;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonUnwrapped;

import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.http.client.configurations.SslOptions;
import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.conditions.ConditionContext;
import io.kestra.core.models.executions.Execution;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.triggers.*;
import io.kestra.core.runners.RunContext;
import io.kestra.core.utils.Rethrow;
import io.kestra.plugin.minio.model.MinioObject;

import io.swagger.v3.oas.annotations.media.Schema;
import lombok.*;
import lombok.experimental.SuperBuilder;

import static io.kestra.core.models.triggers.StatefulTriggerService.*;
import static io.kestra.core.utils.Rethrow.throwFunction;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Schema(
    title = "Trigger a flow on a new file arrival in a MinIO bucket",
    description = "This trigger will list every `interval` a bucket. " +
        "You can search for all files in a bucket or directory in `from` or you can filter the files with a `regExp`. " +
        "The detection is atomic, internally we do a list and interact only with files listed.\n" +
        "Once a file is detected, we download the file on internal storage and processed with declared `action` " +
        "in order to move or delete the files from the bucket (to avoid double detection on new poll)."
)
@Plugin(
    examples = {
        @Example(
            title = "Wait for a list of files on a bucket and iterate through the files.",
            full = true,
            code = """
                id: minio_listen
                namespace: company.team

                tasks:
                  - id: each
                    type: io.kestra.plugin.core.flow.ForEach
                    values: "{{ trigger.objects | jq('.[].uri') }}"
                    tasks:
                      - id: log_object
                        type: io.kestra.plugin.core.log.Log
                        message: "{{ taskrun.value }}"

                triggers:
                  - id: watch
                    type: io.kestra.plugin.minio.Trigger
                    interval: "PT5M"
                    accessKeyId: "{{ secret('MINIO_ACCESS_KEY_ID') }}"
                    secretKeyId: "{{ secret('MINIO_SECRET_KEY_ID') }}"
                    region: "eu-central-1"
                    bucket: "my-bucket"
                    prefix: "sub-dir"
                    action: MOVE
                    moveTo:
                      key: "archive"
                """
        ),
        @Example(
            title = "Wait for a list of files on a bucket and iterate through the files. Delete files manually after processing to prevent infinite triggering.",
            full = true,
            code = """
                id: minio_listen
                namespace: company.team

                tasks:
                  - id: each
                    type: io.kestra.plugin.core.flow.ForEach
                    values: "{{ trigger.objects | jq('.[].key') }}"
                    tasks:
                      - id: log_object
                        type: io.kestra.plugin.core.log.Log
                        message: "{{ taskrun.value }}"
                      - id: delete
                        type: io.kestra.plugin.minio.Delete
                        accessKeyId: "{{ secret('MINIO_ACCESS_KEY_ID') }}"
                        secretKeyId: "{{ secret('MINIO_SECRET_KEY_ID') }}"
                        region: "eu-central-1"
                        bucket: "my-bucket"
                        key: "{{ taskrun.value }}"

                triggers:
                  - id: watch
                    type: io.kestra.plugin.minio.Trigger
                    interval: "PT5M"
                    accessKeyId: "{{ secret('MINIO_ACCESS_KEY_ID') }}"
                    secretKeyId: "{{ secret('MINIO_SECRET_KEY_ID') }}"
                    region: "eu-central-1"
                    bucket: "my-bucket"
                    prefix: "sub-dir"
                    action: NONE
                """
        ),
        @Example(
            title = "Wait for a list of files on a bucket on an S3-compatible storage — here, Spaces Object Storage from Digital Ocean. Iterate through those files, and move it to another folder.",
            full = true,
            code = """
                id: trigger_on_s3_compatible_storage
                namespace: company.team
                tasks:
                  - id: each
                    type: io.kestra.plugin.core.flow.ForEach
                    values: "{{ trigger.objects | jq('.[].uri') }}"
                    tasks:
                      - id: log_object
                        type: io.kestra.plugin.core.log.Log
                        message: "{{ taskrun.value }}"

                triggers:
                  - id: watch
                    type: io.kestra.plugin.minio.Trigger
                    interval: "PT5M"
                    accessKeyId: "{{ secret('MINIO_ACCESS_KEY_ID') }}"
                    secretKeyId: "{{ secret('MINIO_SECRET_KEY_ID') }}"
                    endpoint: https://<region>>.digitaloceanspaces.com
                    bucket: "kestra-test-bucket"
                    prefix: "sub-dir"
                    action: MOVE
                    moveTo:
                      key: archive
                """
        )
    }
)
public class Trigger extends AbstractTrigger implements PollingTriggerInterface, TriggerOutput<Trigger.Output>, MinioConnectionInterface, StatefulTriggerInterface {

    @Builder.Default
    private final Duration interval = Duration.ofSeconds(60);

    @ToString.Exclude
    protected Property<String> accessKeyId;

    @ToString.Exclude
    protected Property<String> secretKeyId;

    protected Property<String> region;

    protected Property<String> endpoint;

    @Schema(title = "The bucket name")
    protected Property<String> bucket;

    @Schema(title = "Limits the response to keys that begin with the specified prefix")
    private Property<String> prefix;

    @Schema(title = "A delimiter is a character you use to group keys")
    private Property<String> delimiter;

    @Schema(title = "Marker to start listing from a specific key")
    private Property<String> marker;

    @Schema(title = "Maximum number of keys to return per request")
    @Builder.Default
    private Property<Integer> maxKeys = Property.ofValue(1000);

    @Schema(title = "Regular expression to filter object keys")
    protected Property<String> regexp;

    @Schema(title = "Filter to apply on listed objects (files, directories, or both)")
    @Builder.Default
    protected final Property<List.Filter> filter = Property.ofValue(List.Filter.BOTH);

    @Schema(title = "Action to apply to listed objects after detection")
    private Property<Downloads.Action> action;

    @Schema(
        title = "The destination bucket and key for the `MOVE` action",
        description = "If key is not specified, objects are moved to the root of the destination bucket with their original file name."
    )
    private Copy.CopyObject moveTo;

    @Builder.Default
    private final Property<On> on = Property.ofValue(On.CREATE_OR_UPDATE);

    private Property<String> stateKey;

    private Property<Duration> stateTtl;

    @Schema(
        title = "Client PEM certificate content",
        description = "PEM client certificate as text, used to authenticate the connection to enterprise AI endpoints."
    )
    @PluginProperty(group = "advanced")
    private Property<String> clientPem;

    @Schema(
        title = "CA PEM certificate content",
        description = "CA certificate as text, used to verify SSL/TLS connections when using custom endpoints."
    )
    @PluginProperty(group = "advanced")
    private Property<String> caPem;

    protected SslOptions ssl;

    protected ProxyConfiguration proxy;

    // A fresh List per evaluate(), so kill() needs a reference rather than a field: a killed cycle must not poison later ones.
    @Getter(AccessLevel.NONE)
    @JsonIgnore
    @ToString.Exclude
    @EqualsAndHashCode.Exclude
    private final transient AtomicReference<List> activeListTask = new AtomicReference<>();

    // Catches a kill landing between one cycle clearing activeListTask and the next publishing its List. Never reset.
    @Getter(AccessLevel.NONE)
    @JsonIgnore
    @ToString.Exclude
    @EqualsAndHashCode.Exclude
    private final transient AtomicBoolean killed = new AtomicBoolean(false);

    @Override
    public Optional<Execution> evaluate(ConditionContext conditionContext, TriggerContext context) throws Exception {
        RunContext runContext = conditionContext.getRunContext();

        var rAction = runContext.render(this.action).as(Downloads.Action.class).orElse(Downloads.Action.NONE);
        if (rAction == Downloads.Action.MOVE && this.moveTo == null) {
            throw new IllegalArgumentException("Action 'MOVE' requires 'moveTo' to be configured.");
        }

        if (this.killed.get()) {
            runContext.logger().debug(
                "MinIO trigger id={} received kill() before this evaluation cycle started; skipping poll",
                this.id
            );
            return Optional.empty();
        }

        var rOn = runContext.render(on).as(On.class).orElse(On.CREATE_OR_UPDATE);
        var rStateKey = runContext.render(stateKey).as(String.class).orElse(StatefulTriggerService.defaultKey(context.getNamespace(), context.getFlowId(), id));
        var rStateTtl = runContext.render(stateTtl).as(Duration.class);

        List task = List.builder()
            .id(this.id)
            .type(List.class.getName())
            .region(this.region)
            .endpoint(this.endpoint)
            .accessKeyId(this.accessKeyId)
            .secretKeyId(this.secretKeyId)
            .bucket(this.bucket)
            .prefix(this.prefix)
            .delimiter(this.delimiter)
            .marker(this.marker)
            .maxKeys(this.maxKeys)
            .regexp(this.regexp)
            .filter(this.filter)
            .caPem(this.caPem)
            .clientPem(this.clientPem)
            .ssl(this.ssl)
            .proxy(this.proxy)
            .build();

        this.activeListTask.set(task);
        // Re-check right after publishing: closes the gap between building the task and the set() above, where
        // a kill() landing in between finds the previous cycle's (null) reference and is otherwise
        // silently dropped, letting the freshly built list run to its full timeout.
        if (this.killed.get()) {
            this.activeListTask.compareAndSet(task, null);
            return Optional.empty();
        }

        List.Output run;
        try {
            run = task.run(runContext);
        } finally {
            this.activeListTask.compareAndSet(task, null);
        }

        // A killed evaluation must not reach the side-effect phase.
        if (this.killed.get()) {
            return Optional.empty();
        }

        if (run.getObjects().isEmpty()) {
            return Optional.empty();
        }

        var previousState = readState(runContext, rStateKey, rStateTtl);

        var actionBlobs = new ArrayList<MinioObject>();

        var toFire = run.getObjects().stream()
            .flatMap(throwFunction(object ->
            {
                var uri = String.format("s3://%s/%s", runContext.render(bucket).as(String.class).orElse(""), object.getKey());
                var modifiedAt = Optional.ofNullable(object.getLastModified()).orElseGet(Instant::now);
                var version = Optional.ofNullable(object.getEtag()).orElse(String.valueOf(modifiedAt.toEpochMilli()));

                var candidate = StatefulTriggerService.Entry.candidate(uri, version, modifiedAt);

                var stateChange = computeAndUpdateState(previousState, candidate, rOn);

                if (stateChange.fire()) {
                    var changeType = stateChange.isNew() ? ChangeType.CREATE : ChangeType.UPDATE;

                    // The pre-writeState check below then discards the partially computed state.
                    if (this.killed.get()) {
                        return Stream.empty();
                    }

                    var download = Download.builder()
                        .id(this.id)
                        .type(Download.class.getName())
                        .region(this.region)
                        .endpoint(this.endpoint)
                        .accessKeyId(this.accessKeyId)
                        .secretKeyId(this.secretKeyId)
                        .bucket(this.bucket)
                        .key(Property.ofValue(object.getKey()))
                        .caPem(this.caPem)
                        .clientPem(this.clientPem)
                        .ssl(this.ssl)
                        .proxy(this.proxy)
                        .build();

                    var downloadOutput = download.run(runContext);
                    MinioObject downloadedBlob = object.withUri(downloadOutput.getUri());

                    actionBlobs.add(object);

                    return Stream.of(
                        TriggeredBlob.builder()
                            .object(downloadedBlob)
                            .changeType(changeType)
                            .build()
                    );
                }

                return Stream.empty();
            }))
            .collect(Collectors.toList());

        // Last point a kill can be honoured: once state is written, objects would be recorded as seen without
        // ever firing, so there is deliberately no check between writeState and performAction.
        if (this.killed.get()) {
            return Optional.empty();
        }

        writeState(runContext, rStateKey, previousState, rStateTtl);

        if (toFire.isEmpty()) {
            return Optional.empty();
        }

        MinioService.performAction(
            runContext, actionBlobs, rAction, runContext.render(this.bucket).as(String.class).orElse(null),
            this, this.moveTo
        );

        var output = Output.builder().objects(toFire).build();
        Execution execution = TriggerService.generateExecution(this, conditionContext, context, output);

        return Optional.of(execution);
    }

    /**
     * Aborts the in-flight listing, if any, and prevents the evaluation from reaching its side effects.
     *
     * <p>
     * Nothing is lost: trigger state is only written once every download has completed, so a killed poll
     * simply does not fire and its objects are picked up again by the next evaluation.
     *
     * <p>
     * {@code stop()} is deliberately not overridden: a graceful stop lets the evaluation drain instead of failing it.
     **/
    @Override
    public void kill() {
        this.killed.set(true);
        Optional.ofNullable(this.activeListTask.get()).ifPresent(List::kill);
    }

    private Rethrow.FunctionChecked<MinioObject, MinioObject, Exception> getMinioObject(RunContext runContext) {
        return object ->
        {
            Download download = Download.builder()
                .id(this.id)
                .type(List.class.getName())
                .region(this.region)
                .endpoint(this.endpoint)
                .accessKeyId(this.accessKeyId)
                .secretKeyId(this.secretKeyId)
                .bucket(this.bucket)
                .key(Property.ofValue(object.getKey()))
                .caPem(this.caPem)
                .clientPem(this.clientPem)
                .ssl(this.ssl)
                .proxy(this.proxy)
                .build();
            Download.Output downloadOutput = download.run(runContext);

            return object.withUri(downloadOutput.getUri());
        };
    }

    @Builder
    @Getter
    public static class Output implements io.kestra.core.models.tasks.Output {
        @Schema(title = "List of blobs that triggered the flow, each with its change type")
        private final java.util.List<TriggeredBlob> objects;
    }

    @Getter
    @AllArgsConstructor
    @Builder
    public static class TriggeredBlob {
        @JsonUnwrapped
        private final MinioObject object;
        private final Trigger.ChangeType changeType;
    }

    public enum ChangeType {
        CREATE,
        UPDATE
    }
}

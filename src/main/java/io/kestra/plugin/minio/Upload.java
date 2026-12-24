package io.kestra.plugin.minio;

import java.io.File;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;

import org.apache.commons.io.FilenameUtils;
import org.jetbrains.annotations.NotNull;

import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Metric;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.executions.metrics.Counter;
import io.kestra.core.models.property.Data;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.property.URIFetcher;
import io.kestra.core.models.tasks.RunnableTask;
import io.kestra.core.runners.RunContext;
import io.kestra.plugin.minio.model.ObjectOutput;

import io.minio.MinioAsyncClient;
import io.minio.ObjectWriteResponse;
import io.minio.UploadObjectArgs;
import io.swagger.v3.oas.annotations.media.Schema;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.ToString;
import lombok.experimental.SuperBuilder;
import reactor.core.publisher.Flux;

import static io.kestra.core.utils.Rethrow.throwFunction;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Plugin(
    examples = {
        @Example(
            full = true,
            code = """
                id: minio_upload
                namespace: company.team

                inputs:
                  - id: file
                    type: FILE

                tasks:
                  - id: upload_to_storage
                    type: io.kestra.plugin.minio.Upload
                    accessKeyId: "<access-key>"
                    secretKeyId: "{{ secret('MINIO_SECRET_KEY_ID') }}"
                    region: "eu-central-1"
                    from: "{{ inputs.file }}"
                    bucket: "my-bucket"
                    key: "path/to/file"
                """
        ),
        @Example(
            title = "Upload file to S3-compatible storage (e.g., DigitalOcean Spaces).",
            full = true,
            code = """
                id: s3_compatible_upload
                namespace: company.team

                tasks:
                  - id: http_download
                    type: io.kestra.plugin.core.http.Download
                    uri: https://huggingface.co/datasets/kestra/datasets/raw/main/csv/orders.csv

                  - id: upload_to_storage
                    type: io.kestra.plugin.minio.Upload
                    accessKeyId: "<access-key>"
                    secretKeyId: "{{ secret('MINIO_SECRET_KEY_ID') }}"
                    endpoint: https://<region>.digitaloceanspaces.com
                    bucket: "kestra-test-bucket"
                    from: "{{ outputs.http_download.uri }}"
                    key: "data/orders.csv"
                """
        ),
        @Example(
            title = "Upload a file through an authenticated HTTP proxy.",
            full = true,
            code = """
                id: minio_upload_proxy
                namespace: company.team

                inputs:
                  - id: file
                    type: FILE

                tasks:
                  - id: upload
                    type: io.kestra.plugin.minio.Upload
                    accessKeyId: "<access-key>"
                    secretKeyId: "{{ secret('MINIO_SECRET_KEY_ID') }}"
                    endpoint: https://minio.example.com
                    region: "eu-central-1"
                    bucket: "my-bucket"
                    from: "{{ inputs.file }}"
                    key: "path/to/file"
                    proxy:
                      type: HTTP
                      address: proxy.example.com
                      port: 3128
                      username: "{{ secret('PROXY_USERNAME') }}"
                      password: "{{ secret('PROXY_PASSWORD') }}"
                """
        )
    },
    metrics = {
        @Metric(
            name = "file.count",
            type = Counter.TYPE,
            unit = "count",
            description = "Number of files successfully uploaded to the MinIO bucket."
        ),
        @Metric(
            name = "file.size",
            type = Counter.TYPE,
            unit = "bytes",
            description = "Size of the uploaded files in bytes."
        )
    }
)
@Schema(
    title = "Upload a file to a MinIO bucket",
    description = "Uploads a file to a MinIO bucket from Kestra's internal storage."
)
public class Upload extends AbstractMinioObject implements RunnableTask<Upload.Output>, Data.From {

    @Schema(
        title = "The key where to upload the file",
        description = "a full key (with filename) or the directory path if from is multiple files."
    )
    @PluginProperty(group = "connection")
    private Property<String> key;

    @Schema(
        title = "The file(s) to upload",
        description = "Can be a single file, a list of files or json array.",
        anyOf = { List.class, String.class, Map.class }
    )
    @NotNull
    @PluginProperty(group = "source")
    private Object from;

    @Schema(
        title = "A standard MIME type describing the format of the contents"
    )
    @PluginProperty(group = "advanced")
    private Property<String> contentType;

    @Schema(
        title = "A map of metadata to store with the object"
    )
    @PluginProperty(group = "advanced")
    private Property<Map<String, String>> metadata;

    @Override
    public Output run(RunContext runContext) throws Exception {
        String bucket = runContext.render(this.bucket).as(String.class).orElseThrow();
        String baseKey = runContext.render(this.key).as(String.class).orElseThrow();

        Map<String, String> filesToUpload = parseFromProperty(runContext);
        if (filesToUpload.isEmpty()) {
            throw new IllegalArgumentException("No files to upload: the 'from' property contains an empty collection or array");
        }

        try (MinioAsyncClient client = this.asyncClient(runContext)) {

            if (filesToUpload.size() == 1) {
                return uploadSingle(runContext, client, bucket, baseKey, filesToUpload.values().iterator().next());
            } else {
                return uploadMultiple(runContext, client, bucket, baseKey, filesToUpload);
            }
        }
    }

    private Map<String, String> parseFromProperty(RunContext runContext) throws Exception {
        Data data = Data.from(this.from);

        // URIs are rendered here or by Data, and must not be rendered again afterwards.
        if (this.from instanceof String fromString) {
            var rFrom = runContext.render(fromString);
            if (URIFetcher.supports(rFrom)) {
                return uriListToMap(java.util.List.of(rFrom));
            }
        }

        // Data returns a list of strings unrendered.
        if (this.from instanceof java.util.List<?> fromList && fromList.stream().allMatch(String.class::isInstance)) {
            return uriListToMap(
                fromList.stream()
                    .map(throwFunction(item -> runContext.render((String) item)))
                    .toList()
            );
        }

        try {
            Function<Map<String, Object>, Map<String, String>> mapper = map ->
            {
                Map<String, String> result = new HashMap<>();
                for (Map.Entry<String, Object> entry : map.entrySet()) {
                    result.put(entry.getKey(), entry.getValue().toString());
                }
                return result;
            };

            @SuppressWarnings("unchecked")
            Flux<Map<String, String>> rFromMap = data.readAs(runContext, (Class<Map<String, String>>) Map.of().getClass(), mapper);
            return Objects.requireNonNull(rFromMap.blockFirst());
        } catch (Exception e) {
            runContext.logger().debug("'from' property is not a Map, trying List...", e);
        }

        java.util.List<String> uris = null;
        try {
            @SuppressWarnings("unchecked")
            Flux<java.util.List<String>> asList = data.readAs(
                runContext, (Class<java.util.List<String>>) java.util.List.of().getClass(),
                raw -> raw.keySet().stream().toList()
            );
            uris = asList.flatMapIterable(i -> i).collectList().block();
        } catch (Exception e) {
            runContext.logger().debug("'from' property is not a List, trying String...", e);
        }
        // Outside the try, so that a name collision is not taken for a parsing failure.
        if (uris != null) {
            return uriListToMap(uris);
        }

        Flux<String> rFromString = data.readAs(runContext, String.class, Object::toString);
        return uriListToMap(Objects.requireNonNull(rFromString.collectList().block()));
    }

    private Map<String, String> uriListToMap(java.util.List<String> rUriList) {
        Map<String, String> rUriMap = new HashMap<>();
        for (String rUri : rUriList) {
            var name = FilenameUtils.getName(rUri);
            var previous = rUriMap.put(name, rUri);
            if (previous != null && !previous.equals(rUri)) {
                throw new IllegalArgumentException(
                    "'" + previous + "' and '" + rUri + "' would both be uploaded as '" + name
                        + "'. Set 'from' to a map of object names to URIs to choose distinct names."
                );
            }
        }
        return rUriMap;
    }

    private Output uploadSingle(RunContext runContext, MinioAsyncClient client,
        String bucket, String key, String uri) throws Exception {
        File tmp = copyTemp(runContext, uri);

        UploadObjectArgs.Builder builder = UploadObjectArgs.builder()
            .bucket(bucket)
            .object(key)
            .filename(tmp.getAbsolutePath());

        applyOptions(runContext, builder);

        ObjectWriteResponse res = client.uploadObject(builder.build()).get();

        runContext.metric(Counter.of("file.count", 1));
        runContext.metric(Counter.of("file.size", tmp.length()));

        return Output.builder()
            .bucket(bucket)
            .key(key)
            .eTag(res.etag())
            .versionId(res.versionId())
            .build();
    }

    private Output uploadMultiple(RunContext runContext, MinioAsyncClient client,
        String bucket, String baseKey, Map<String, String> files) throws Exception {

        for (Map.Entry<String, String> entry : files.entrySet()) {
            String relativeName = entry.getKey();
            String uri = entry.getValue();
            String finalKey = Path.of(baseKey, relativeName).toString();

            File tmp = copyTemp(runContext, uri);

            UploadObjectArgs.Builder builder = UploadObjectArgs.builder()
                .bucket(bucket)
                .object(finalKey)
                .filename(tmp.getAbsolutePath());

            applyOptions(runContext, builder);

            ObjectWriteResponse res = client.uploadObject(builder.build()).get();

            runContext.metric(Counter.of("file.count", 1));
            runContext.metric(Counter.of("file.size", tmp.length()));
        }

        return Output.builder()
            .bucket(bucket)
            .key(baseKey)
            .build();
    }

    private File copyTemp(RunContext runContext, String uri) throws Exception {
        File temp = runContext.workingDir().createTempFile(FilenameUtils.getExtension(uri)).toFile();
        URI from = new URI(uri);
        Files.copy(runContext.storage().getFile(from), temp.toPath(), StandardCopyOption.REPLACE_EXISTING);
        return temp;
    }

    private void applyOptions(RunContext runContext, UploadObjectArgs.Builder builder) throws Exception {
        var metadataValue = runContext.render(this.metadata).asMap(String.class, String.class);
        if (!metadataValue.isEmpty()) {
            builder.userMetadata(metadataValue);
        }

        if (this.contentType != null) {
            builder.contentType(runContext.render(this.contentType).as(String.class).orElseThrow());
        }
    }

    @SuperBuilder
    @Getter
    public static class Output extends ObjectOutput implements io.kestra.core.models.tasks.Output {
        @Schema(title = "The bucket name")
        private final String bucket;
        @Schema(title = "The object key")
        private final String key;
    }
}

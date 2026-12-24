package io.kestra.plugin.minio;

import java.io.ByteArrayInputStream;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Stream;

import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestFactory;
import org.mockito.ArgumentCaptor;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.Task;
import io.kestra.core.runners.RunContext;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.storages.StorageInterface;
import io.kestra.core.tenant.TenantService;
import io.kestra.core.utils.IdUtils;
import io.kestra.core.utils.TestsUtils;

import io.minio.DownloadObjectArgs;
import io.minio.MinioAsyncClient;
import io.minio.ObjectWriteResponse;
import io.minio.UploadObjectArgs;
import jakarta.inject.Inject;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.*;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@KestraTest
class RenderOnceTest {
    private static final String EXPRESSION_URI = "kestra:///{{ 'other' }}.txt";

    @Inject
    private RunContextFactory runContextFactory;

    @Inject
    private StorageInterface storageInterface;

    // Forms of `from` which reference the `uri` input, each resolving to one file.
    @TestFactory
    Stream<DynamicTest> shouldRenderFromOnce() {
        return Stream.of(
            Map.entry("single string", "{{ inputs.uri }}"),
            Map.entry("JSON list string", "[\"{{ inputs.uri }}\"]"),
            Map.entry("inline list", new ArrayList<>(java.util.List.of("{{ inputs.uri }}"))),
            Map.entry("map", Map.of("file.txt", "{{ inputs.uri }}"))
        ).map(form -> DynamicTest.dynamicTest(form.getKey(), () ->
        {
            var upload = upload(form.getValue());
            var runContext = runContext(upload, Map.of("uri", EXPRESSION_URI));

            var exception = assertThrows(URISyntaxException.class, () -> upload.run(runContext));

            assertThat(exception.getInput(), is(EXPRESSION_URI));
        }));
    }

    @Test
    void shouldNotRenderItemsOfRenderedJsonList() throws Exception {
        var upload = upload("{{ inputs.files }}");
        var runContext = runContext(upload, Map.of("files", "[\"" + EXPRESSION_URI + "\"]"));

        var exception = assertThrows(URISyntaxException.class, () -> upload.run(runContext));

        assertThat(exception.getInput(), is(EXPRESSION_URI));
    }

    @Test
    void shouldNameObjectsAfterRenderedUrisOfInlineList() throws Exception {
        var first = put("first.txt", "{{ 7 * 7 }}");
        var second = put("second.txt", "second");
        var client = mock(MinioAsyncClient.class);
        var contents = recordUploads(client);

        var upload = upload(new ArrayList<>(java.util.List.of("{{ inputs.first }}", "{{ inputs.second }}")), client);

        upload.run(runContext(upload, Map.of("first", first.toString(), "second", second.toString())));

        assertThat(contents, allOf(
            aMapWithSize(2),
            hasEntry("dir/first.txt", "{{ 7 * 7 }}"),
            hasEntry("dir/second.txt", "second")
        ));
    }

    @TestFactory
    Stream<DynamicTest> shouldRejectDifferentUrisWithTheSameName() {
        return Stream.of(
            Map.entry("inline list", new ArrayList<>(java.util.List.of("{{ inputs.first }}", "{{ inputs.second }}"))),
            Map.entry("JSON list string", "[\"{{ inputs.first }}\", \"{{ inputs.second }}\"]")
        ).map(form -> DynamicTest.dynamicTest(form.getKey(), () ->
        {
            var first = put("data.csv", "first");
            var second = put("data.csv", "second");
            var client = mock(MinioAsyncClient.class);
            var upload = upload(form.getValue(), client);
            var runContext = runContext(upload, Map.of("first", first.toString(), "second", second.toString()));

            var exception = assertThrows(IllegalArgumentException.class, () -> upload.run(runContext));

            assertThat(exception.getMessage(), allOf(
                containsString(first.toString()),
                containsString(second.toString()),
                containsString("map of object names to URIs")
            ));
            verifyNoInteractions(client);
        }));
    }

    @Test
    void shouldUploadOnceTheSameUriListedTwice() throws Exception {
        var file = put("data.csv", "content");
        var client = mock(MinioAsyncClient.class);
        var contents = recordUploads(client);
        var upload = upload(new ArrayList<>(java.util.List.of("{{ inputs.file }}", "{{ inputs.file }}")), client);

        upload.run(runContext(upload, Map.of("file", file.toString())));

        assertThat(contents, allOf(aMapWithSize(1), hasEntry("dir", "content")));
    }

    @Test
    void shouldUploadSameFileNamesUnderTheNamesOfAMap() throws Exception {
        var first = put("data.csv", "first");
        var second = put("data.csv", "second");
        var client = mock(MinioAsyncClient.class);
        var contents = recordUploads(client);
        var upload = upload(Map.of("a.csv", "{{ inputs.first }}", "b.csv", "{{ inputs.second }}"), client);

        upload.run(runContext(upload, Map.of("first", first.toString(), "second", second.toString())));

        assertThat(contents, allOf(aMapWithSize(2), hasEntry("dir/a.csv", "first"), hasEntry("dir/b.csv", "second")));
    }

    @Test
    void shouldNotRenderVersionIdAgain() throws Exception {
        var client = mock(MinioAsyncClient.class);
        when(client.downloadObject(any())).thenAnswer(invocation ->
        {
            DownloadObjectArgs args = invocation.getArgument(0);
            Files.writeString(Path.of(args.filename()), "content");
            return CompletableFuture.completedFuture(null);
        });
        var download = spy(
            Download.builder()
                .id(IdUtils.create())
                .type(Download.class.getName())
                .bucket(Property.ofValue("bucket"))
                .key(Property.ofValue("file.txt"))
                .versionId(Property.ofExpression("{{ inputs.version }}"))
                .build()
        );
        doReturn(client).when(download).asyncClient(any());

        download.run(runContext(download, Map.of("version", "{{ 7 * 7 }}")));

        var args = ArgumentCaptor.forClass(DownloadObjectArgs.class);
        verify(client).downloadObject(args.capture());
        assertThat(args.getValue().versionId(), is("{{ 7 * 7 }}"));
    }

    // Object name to content of everything uploaded through the mocked client.
    private Map<String, String> recordUploads(MinioAsyncClient client) throws Exception {
        var contents = new LinkedHashMap<String, String>();
        var response = mock(ObjectWriteResponse.class);
        when(client.uploadObject(any())).thenAnswer(invocation ->
        {
            UploadObjectArgs args = invocation.getArgument(0);
            contents.put(args.object(), Files.readString(Path.of(args.filename())));
            return CompletableFuture.completedFuture(response);
        });
        return contents;
    }

    // An upload spied to use a mocked client.
    private Upload upload(Object from) throws Exception {
        return upload(from, mock(MinioAsyncClient.class));
    }

    private Upload upload(Object from, MinioAsyncClient client) throws Exception {
        var upload = spy(Upload.builder()
            .id(IdUtils.create())
            .type(Upload.class.getName())
            .bucket(Property.ofValue("bucket"))
            .key(Property.ofValue("dir"))
            .from(from)
            .build());
        doReturn(client).when(upload).asyncClient(any());
        return upload;
    }

    private RunContext runContext(Task task, Map<String, Object> inputs) {
        return TestsUtils.mockRunContext(runContextFactory, task, inputs);
    }

    private URI put(String name, String content) throws Exception {
        return storageInterface.put(
            TenantService.MAIN_TENANT,
            null,
            new URI("/" + IdUtils.create() + "/" + name),
            new ByteArrayInputStream(content.getBytes(StandardCharsets.UTF_8))
        );
    }
}

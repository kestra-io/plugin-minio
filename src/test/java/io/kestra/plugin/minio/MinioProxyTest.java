package io.kestra.plugin.minio;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Proxy;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Base64;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.http.client.configurations.SslOptions;
import io.kestra.core.models.property.Property;
import io.kestra.core.utils.IdUtils;

import okhttp3.Authenticator;
import okhttp3.OkHttpClient;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.*;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Exercises the {@code proxy} property against an in-process proxy that answers 407 until it receives the
 * expected Basic credentials, then relays to the MinIO container. The container is reached over plain HTTP, so
 * the proxy sees absolute-form requests rather than CONNECT tunnels.
 */
class MinioProxyTest extends AbstractMinIoTest {
    private static final String USER = "proxy-user";
    private static final String PASSWORD = "proxy-secret";
    private static final Set<String> HOP_BY_HOP = Set.of(
        "host", "content-length", "connection", "expect", "upgrade", "transfer-encoding", "keep-alive",
        "proxy-authorization", "proxy-connection", "te", "trailer"
    );

    private HttpServer proxyServer;
    private final HttpClient relay = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();
    private final AtomicInteger rejected = new AtomicInteger();
    private final java.util.List<String> relayedMethods = new CopyOnWriteArrayList<>();

    @BeforeEach
    void startProxy() throws IOException {
        String expected = "Basic " + Base64.getEncoder().encodeToString((USER + ":" + PASSWORD).getBytes(StandardCharsets.UTF_8));

        proxyServer = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        proxyServer.createContext("/", exchange ->
        {
            try {
                if (!expected.equals(exchange.getRequestHeaders().getFirst("Proxy-Authorization"))) {
                    rejected.incrementAndGet();
                    exchange.getResponseHeaders().add("Proxy-Authenticate", "Basic realm=\"test\"");
                    exchange.getRequestBody().readAllBytes();
                    exchange.sendResponseHeaders(407, -1);
                    return;
                }
                relayedMethods.add(exchange.getRequestMethod());
                relay(exchange);
            } catch (Exception e) {
                exchange.sendResponseHeaders(502, -1);
            } finally {
                exchange.close();
            }
        });
        proxyServer.start();
    }

    @AfterEach
    void stopProxy() {
        proxyServer.stop(0);
        relay.close();
    }

    private void relay(HttpExchange exchange) throws Exception {
        byte[] body = exchange.getRequestBody().readAllBytes();

        HttpRequest.Builder request = HttpRequest.newBuilder(exchange.getRequestURI())
            .method(
                exchange.getRequestMethod(),
                body.length == 0 ? HttpRequest.BodyPublishers.noBody() : HttpRequest.BodyPublishers.ofByteArray(body)
            );
        exchange.getRequestHeaders().forEach((name, values) ->
        {
            if (!HOP_BY_HOP.contains(name.toLowerCase(Locale.ROOT))) {
                values.forEach(value -> request.header(name, value));
            }
        });

        HttpResponse<byte[]> response = relay.send(request.build(), HttpResponse.BodyHandlers.ofByteArray());
        response.headers().map().forEach((name, values) ->
        {
            if (!HOP_BY_HOP.contains(name.toLowerCase(Locale.ROOT)) && !name.startsWith(":")) {
                values.forEach(value -> exchange.getResponseHeaders().add(name, value));
            }
        });

        byte[] payload = response.body();
        boolean head = "HEAD".equals(exchange.getRequestMethod());
        if (head) {
            // The server computes Content-Length from the body, which a HEAD response does not have: forward the real one.
            response.headers().firstValue("Content-Length").ifPresent(v -> exchange.getResponseHeaders().set("Content-Length", v));
        }
        exchange.sendResponseHeaders(response.statusCode(), head || payload.length == 0 ? -1 : payload.length);
        if (!head && payload.length > 0) {
            exchange.getResponseBody().write(payload);
        }
    }

    private ProxyConfiguration proxy(String password) {
        return ProxyConfiguration.builder()
            .type(Property.ofValue(Proxy.Type.HTTP))
            .address(Property.ofValue(proxyServer.getAddress().getAddress().getHostAddress()))
            .port(Property.ofValue(proxyServer.getAddress().getPort()))
            .username(Property.ofValue(USER))
            .password(Property.ofValue(password))
            .build();
    }

    @Test
    void syncClientSendsThroughAnAuthenticatedProxy() throws Exception {
        CreateBucket task = CreateBucket.builder()
            .id(IdUtils.create())
            .type(CreateBucket.class.getName())
            .endpoint(Property.ofValue(minIOContainer.getS3URL()))
            .accessKeyId(Property.ofValue(minIOContainer.getUserName()))
            .secretKeyId(Property.ofValue(minIOContainer.getPassword()))
            .region(Property.ofValue(minIOContainer.getRegion()))
            .bucket(Property.ofValue(BUCKET))
            .proxy(proxy(PASSWORD))
            .build();

        assertThat(task.run(runContext(task)).getBucket(), is(BUCKET));

        assertThat(rejected.get(), greaterThan(0));
        assertThat(relayedMethods, not(empty()));
    }

    @Test
    void asyncClientSendsThroughAnAuthenticatedProxy() throws Exception {
        createBucket();

        Upload task = Upload.builder()
            .id(IdUtils.create())
            .type(Upload.class.getName())
            .endpoint(Property.ofValue(minIOContainer.getS3URL()))
            .accessKeyId(Property.ofValue(minIOContainer.getUserName()))
            .secretKeyId(Property.ofValue(minIOContainer.getPassword()))
            .region(Property.ofValue(minIOContainer.getRegion()))
            .bucket(Property.ofValue(BUCKET))
            .from(storagePut(null).toString())
            .key(Property.ofValue("proxied/file.yml"))
            .proxy(proxy(PASSWORD))
            .build();

        assertThat(task.run(runContext(task)).getKey(), is("proxied/file.yml"));

        assertThat(rejected.get(), greaterThan(0));
        assertThat(relayedMethods, hasItem("PUT"));
    }

    @Test
    void nestedTasksForwardTheProxy() throws Exception {
        createBucket();
        upload("nested");

        Downloads task = Downloads.builder()
            .id(IdUtils.create())
            .type(Downloads.class.getName())
            .endpoint(Property.ofValue(minIOContainer.getS3URL()))
            .accessKeyId(Property.ofValue(minIOContainer.getUserName()))
            .secretKeyId(Property.ofValue(minIOContainer.getPassword()))
            .region(Property.ofValue(minIOContainer.getRegion()))
            .bucket(Property.ofValue(BUCKET))
            .prefix(Property.ofValue("nested"))
            .action(Property.ofValue(Downloads.Action.DELETE))
            .proxy(proxy(PASSWORD))
            .build();

        var output = task.run(runContext(task));
        assertThat(output.getObjects(), hasSize(1));

        // GET comes from the nested List and the async download, DELETE from the nested Delete.
        assertThat(relayedMethods, hasItems("GET", "DELETE"));

        // The object is really gone, which the proxied Delete must have done.
        List list = list()
            .endpoint(Property.ofValue(minIOContainer.getS3URL()))
            .accessKeyId(Property.ofValue(minIOContainer.getUserName()))
            .secretKeyId(Property.ofValue(minIOContainer.getPassword()))
            .region(Property.ofValue(minIOContainer.getRegion()))
            .bucket(Property.ofValue(BUCKET))
            .prefix(Property.ofValue("nested"))
            .build();
        assertThat(list.run(runContext(list)).getObjects(), empty());
    }

    @Test
    void wrongPasswordFailsWithoutLooping() throws Exception {
        CreateBucket task = CreateBucket.builder()
            .id(IdUtils.create())
            .type(CreateBucket.class.getName())
            .endpoint(Property.ofValue(minIOContainer.getS3URL()))
            .accessKeyId(Property.ofValue(minIOContainer.getUserName()))
            .secretKeyId(Property.ofValue(minIOContainer.getPassword()))
            .region(Property.ofValue(minIOContainer.getRegion()))
            .bucket(Property.ofValue(BUCKET))
            .proxy(proxy("wrong"))
            .build();

        assertThrows(Exception.class, () -> task.run(runContext(task)));
        assertThat(relayedMethods, empty());
        // One unauthenticated attempt plus one with the rejected credentials, then it stops.
        assertThat(rejected.get(), lessThanOrEqualTo(2));
    }

    @Test
    void directTypeAndMissingProxyDoNotUseTheProxy() throws Exception {
        ProxyConfiguration direct = ProxyConfiguration.builder()
            .type(Property.ofValue(Proxy.Type.DIRECT))
            .address(Property.ofValue(proxyServer.getAddress().getAddress().getHostAddress()))
            .port(Property.ofValue(proxyServer.getAddress().getPort()))
            .build();

        for (ProxyConfiguration configuration : new ProxyConfiguration[] { direct, null }) {
            CreateBucket task = CreateBucket.builder()
                .id(IdUtils.create())
                .type(CreateBucket.class.getName())
                .endpoint(Property.ofValue(minIOContainer.getS3URL()))
                .accessKeyId(Property.ofValue(minIOContainer.getUserName()))
                .secretKeyId(Property.ofValue(minIOContainer.getPassword()))
                .region(Property.ofValue(minIOContainer.getRegion()))
                .bucket(Property.ofValue(BUCKET + (configuration == null ? "b" : "a")))
                .proxy(configuration)
                .build();

            task.run(runContext(task));
        }

        assertThat(rejected.get(), is(0));
        assertThat(relayedMethods, empty());
    }

    @Test
    void proxyAddressAndPortAreRequired() {
        CreateBucket task = CreateBucket.builder()
            .id(IdUtils.create())
            .type(CreateBucket.class.getName())
            .endpoint(Property.ofValue(minIOContainer.getS3URL()))
            .bucket(Property.ofValue(BUCKET))
            .proxy(ProxyConfiguration.builder().type(Property.ofValue(Proxy.Type.HTTP)).build())
            .build();

        var exception = assertThrows(IllegalArgumentException.class, () -> task.client(runContext(task)));
        assertThat(exception.getMessage(), containsString("address"));
    }

    @Test
    void proxyCombinesWithEveryTlsOption() throws Exception {
        Path certDir = Path.of("src/test/resources/mtls");
        String caPem = Files.readString(certDir.resolve("ca-cert.pem"));
        String clientPem = Files.readString(certDir.resolve("client-cert-key.pem"));
        ProxyConfiguration proxy = proxy(PASSWORD);

        var plain = built(List.builder().proxy(proxy));
        var insecure = built(
            List.builder().proxy(proxy)
                .ssl(SslOptions.builder().insecureTrustAllCertificates(Property.ofValue(true)).build())
        );
        var pem = built(
            List.builder().proxy(proxy)
                .caPem(Property.ofValue(caPem))
                .clientPem(Property.ofValue(clientPem))
        );
        var tlsOnly = built(
            List.builder()
                .ssl(SslOptions.builder().insecureTrustAllCertificates(Property.ofValue(true)).build())
        );

        for (var client : java.util.List.of(plain, insecure, pem)) {
            assertThat(client.proxy(), is(notNullValue()));
            assertThat(client.proxy().type(), is(Proxy.Type.HTTP));
            assertThat(client.proxyAuthenticator(), is(not(Authenticator.NONE)));
        }
        // The TLS-only client keeps its custom socket factory next to the proxy ones.
        assertThat(insecure.sslSocketFactory(), is(not(plain.sslSocketFactory())));
        assertThat(pem.sslSocketFactory(), is(not(plain.sslSocketFactory())));
        assertThat(tlsOnly.proxy(), is(nullValue()));
    }

    private OkHttpClient built(List.ListBuilder<?, ?> builder) throws Exception {
        var task = builder
            .id(IdUtils.create())
            .type(List.class.getName())
            .endpoint(Property.ofValue(minIOContainer.getS3URL()))
            .bucket(Property.ofValue(BUCKET))
            .build();

        try (var cancellable = task.cancellableClient(runContext(task))) {
            return cancellable.httpClient();
        }
    }
}

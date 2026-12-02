package io.kestra.plugin.minio;

import java.io.IOException;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Proxy;
import java.net.ServerSocket;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyFactory;
import java.security.KeyStore;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.security.spec.PKCS8EncodedKeySpec;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLSocket;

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
import okhttp3.Request;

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
        var expected = "Basic " + Base64.getEncoder().encodeToString((USER + ":" + PASSWORD).getBytes(StandardCharsets.UTF_8));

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
        var body = exchange.getRequestBody().readAllBytes();

        var request = HttpRequest.newBuilder(exchange.getRequestURI())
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

        var response = relay.send(request.build(), HttpResponse.BodyHandlers.ofByteArray());
        response.headers().map().forEach((name, values) ->
        {
            if (!HOP_BY_HOP.contains(name.toLowerCase(Locale.ROOT)) && !name.startsWith(":")) {
                values.forEach(value -> exchange.getResponseHeaders().add(name, value));
            }
        });

        var payload = response.body();
        var head = "HEAD".equals(exchange.getRequestMethod());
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
        var task = CreateBucket.builder()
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

        assertThat(rejected.get(), is(0));
        assertThat(relayedMethods, not(empty()));
    }

    @Test
    void asyncClientSendsThroughAnAuthenticatedProxy() throws Exception {
        createBucket();

        var task = Upload.builder()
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

        assertThat(rejected.get(), is(0));
        assertThat(relayedMethods, hasItem("PUT"));
    }

    @Test
    void nestedTasksForwardTheProxy() throws Exception {
        createBucket();
        upload("nested");

        var task = Downloads.builder()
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
        var list = list()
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
    void deleteListForwardsTheProxyToItsNestedListing() throws Exception {
        createBucket();
        upload("deletelist");

        var task = DeleteList.builder()
            .id(IdUtils.create())
            .type(DeleteList.class.getName())
            .endpoint(Property.ofValue(minIOContainer.getS3URL()))
            .accessKeyId(Property.ofValue(minIOContainer.getUserName()))
            .secretKeyId(Property.ofValue(minIOContainer.getPassword()))
            .region(Property.ofValue(minIOContainer.getRegion()))
            .bucket(Property.ofValue(BUCKET))
            .prefix(Property.ofValue("deletelist"))
            .proxy(proxy(PASSWORD))
            .build();

        var output = task.run(runContext(task));
        assertThat(output.getCount(), is(1L));

        // Without forwarding, the nested listing would bypass the proxy and only DELETE would be relayed.
        assertThat(relayedMethods, hasItems("GET", "DELETE"));
        assertThat(rejected.get(), is(0));
    }

    @Test
    void wrongPasswordFailsWithoutLooping() throws Exception {
        var task = CreateBucket.builder()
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
        // Credentials go out with the first plain-http request, then once more per hop after the rejection; the authenticator gives up after that.
        assertThat(rejected.get(), is(lessThanOrEqualTo(2)));
    }

    @Test
    void proxyCredentialsAreNotForwardedToAnHttpsRedirectTarget() throws Exception {
        var certDir = Path.of("src/test/resources/mtls");
        var sslContext = serverSslContext(certDir);
        var plainHeaders = new CopyOnWriteArrayList<String>();
        var tunnelledHeaders = new CopyOnWriteArrayList<String>();

        // Raw proxy: answers the plain-http request with a 302 to https, then terminates the CONNECT tunnel with TLS
        // so the request sent inside it (the redirect follow-up) can be inspected.
        try (var server = new ServerSocket(0, 50, InetAddress.getLoopbackAddress())) {
            var port = server.getLocalPort();
            var serving = Thread.ofVirtual().start(() ->
            {
                try {
                    for (var i = 0; i < 2; i++) {
                        try (var socket = server.accept()) {
                            var head = readHead(socket.getInputStream());
                            if (head.getFirst().startsWith("CONNECT")) {
                                socket.getOutputStream().write("HTTP/1.1 200 Connection Established\r\n\r\n".getBytes(StandardCharsets.US_ASCII));
                                socket.getOutputStream().flush();
                                try (var tls = (SSLSocket) sslContext.getSocketFactory().createSocket(socket, null, socket.getPort(), true)) {
                                    tls.setUseClientMode(false);
                                    tunnelledHeaders.addAll(readHead(tls.getInputStream()));
                                    tls.getOutputStream().write("HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n".getBytes(StandardCharsets.US_ASCII));
                                    tls.getOutputStream().flush();
                                }
                            } else {
                                plainHeaders.addAll(head);
                                socket.getOutputStream().write(
                                    ("HTTP/1.1 302 Found\r\nLocation: https://localhost:" + port + "/redirected\r\nContent-Length: 0\r\n\r\n")
                                        .getBytes(StandardCharsets.US_ASCII)
                                );
                                socket.getOutputStream().flush();
                            }
                        }
                    }
                } catch (Exception ignored) {
                    // The assertions below report whatever the client did not manage to send.
                }
            });

            var configuration = ProxyConfiguration.builder()
                .type(Property.ofValue(Proxy.Type.HTTP))
                .address(Property.ofValue(server.getInetAddress().getHostAddress()))
                .port(Property.ofValue(port))
                .username(Property.ofValue(USER))
                .password(Property.ofValue(PASSWORD))
                .build();
            var task = List.builder()
                .id(IdUtils.create())
                .type(List.class.getName())
                .endpoint(Property.ofValue(minIOContainer.getS3URL()))
                .bucket(Property.ofValue(BUCKET))
                .caPem(Property.ofValue(Files.readString(certDir.resolve("ca-cert.pem"))))
                .clientPem(Property.ofValue(Files.readString(certDir.resolve("client-cert-key.pem"))))
                .proxy(configuration)
                .build();

            try (var cancellable = task.cancellableClient(runContext(task))) {
                var request = new Request.Builder().url("http://" + IdUtils.create().toLowerCase(Locale.ROOT) + ".test/start").build();
                try (var response = cancellable.httpClient().newCall(request).execute()) {
                    assertThat(response.code(), is(200));
                }
            }
            serving.join(5000);
        }

        // The plain-http hop gets the credentials up front, but the redirect follow-up must not carry them.
        assertThat(plainHeaders, hasItem(startsWith("Proxy-Authorization: Basic")));
        assertThat(tunnelledHeaders, hasItem(startsWith("GET /redirected")));
        assertThat(tunnelledHeaders.stream().map(h -> h.toLowerCase(Locale.ROOT)).toList(), not(hasItem(startsWith("proxy-authorization"))));
    }

    private static java.util.List<String> readHead(InputStream in) throws IOException {
        var lines = new ArrayList<String>();
        var line = new StringBuilder();
        int read;
        while ((read = in.read()) != -1) {
            if (read == '\n') {
                if (line.isEmpty()) {
                    break;
                }
                lines.add(line.toString());
                line.setLength(0);
            } else if (read != '\r') {
                line.append((char) read);
            }
        }
        return lines;
    }

    private static SSLContext serverSslContext(Path certDir) throws Exception {
        var key = KeyFactory.getInstance("RSA").generatePrivate(
            new PKCS8EncodedKeySpec(Base64.getMimeDecoder().decode(
                Files.readString(certDir.resolve("server-key.pem")).replaceAll("-----[A-Z ]+-----", "")
            ))
        );
        Certificate certificate;
        try (var in = Files.newInputStream(certDir.resolve("server-cert.pem"))) {
            certificate = CertificateFactory.getInstance("X.509").generateCertificate(in);
        }
        var keyStore = KeyStore.getInstance("PKCS12");
        keyStore.load(null, null);
        keyStore.setKeyEntry("server", key, new char[0], new Certificate[] { certificate });
        var factory = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        factory.init(keyStore, new char[0]);
        var context = SSLContext.getInstance("TLS");
        context.init(factory.getKeyManagers(), null, null);
        return context;
    }

    @Test
    void directTypeAndMissingProxyDoNotUseTheProxy() throws Exception {
        var direct = ProxyConfiguration.builder()
            .type(Property.ofValue(Proxy.Type.DIRECT))
            .address(Property.ofValue(proxyServer.getAddress().getAddress().getHostAddress()))
            .port(Property.ofValue(proxyServer.getAddress().getPort()))
            .build();

        for (var configuration : new ProxyConfiguration[] { direct, null }) {
            var task = CreateBucket.builder()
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
        var task = CreateBucket.builder()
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
        var certDir = Path.of("src/test/resources/mtls");
        var caPem = Files.readString(certDir.resolve("ca-cert.pem"));
        var clientPem = Files.readString(certDir.resolve("client-cert-key.pem"));
        var proxy = proxy(PASSWORD);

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

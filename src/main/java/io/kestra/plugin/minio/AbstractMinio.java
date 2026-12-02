package io.kestra.plugin.minio;

import java.io.ByteArrayInputStream;
import java.net.InetSocketAddress;
import java.net.Proxy;
import java.nio.charset.StandardCharsets;
import java.security.cert.X509Certificate;

import javax.net.ssl.*;

import org.apache.commons.lang3.StringUtils;
import org.apache.hc.core5.ssl.SSLContexts;

import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.runners.RunContext;

import io.minio.Http;
import io.minio.MinioAsyncClient;
import io.minio.MinioClient;
import okhttp3.Credentials;
import okhttp3.OkHttpClient;

public interface AbstractMinio extends MinioConnectionInterface {

    /**
     * A {@link MinioClient} paired with the {@link OkHttpClient} that executes its requests.
     *
     * <p>
     * MinIO never retains the {@code okhttp3.Call} it enqueues, so this HTTP client's dispatcher is the
     * only supported handle for aborting a request that is already in flight. Tasks that must stay
     * interruptible hold this pair for the duration of the operation and call
     * {@link #cancelInFlightRequests()} from their {@code kill()} method.
     */
    record CancellableClient(MinioClient client, OkHttpClient httpClient) implements AutoCloseable {

        /**
         * Aborts every request currently queued or running on this client.
         *
         * <p>
         * Safe to call at any point: it is a no-op when nothing is in flight, and since each client is
         * built with its own dispatcher it can never abort another operation's requests.
         */
        public void cancelInFlightRequests() {
            httpClient.dispatcher().cancelAll();
        }

        @Override
        public void close() throws Exception {
            client.close();
        }
    }

    default MinioClient client(final RunContext runContext) throws Exception {
        MinioConnection.MinioClientConfig minioClientConfig = minioClientConfig(runContext);

        MinioClient.Builder clientBuilder = MinioClient.builder();

        if (
            StringUtils.isNotEmpty(minioClientConfig.accessKeyId()) &&
                StringUtils.isNotEmpty(minioClientConfig.secretKeyId())
        ) {
            clientBuilder.credentials(minioClientConfig.accessKeyId(), minioClientConfig.secretKeyId());
        }

        if (StringUtils.isNotEmpty(minioClientConfig.endpoint())) {
            clientBuilder.endpoint(minioClientConfig.endpoint());
        }

        if (StringUtils.isNotEmpty(minioClientConfig.region())) {
            clientBuilder.region(minioClientConfig.region());
        }

        OkHttpClient httpClient = buildHttpClient(minioClientConfig, runContext);
        if (httpClient != null) {
            // Built here and referenced by nothing else, so the MinIO client owns it and must release it on close().
            clientBuilder.httpClient(httpClient, true);
        }

        return clientBuilder.build();
    }

    /**
     * Builds a client whose in-flight requests can be cancelled.
     *
     * <p>
     * Callers that do not need cancellation should use {@link #client(RunContext)}.
     */
    default CancellableClient cancellableClient(final RunContext runContext) throws Exception {
        MinioConnection.MinioClientConfig minioClientConfig = minioClientConfig(runContext);

        MinioClient.Builder clientBuilder = MinioClient.builder();

        if (
            StringUtils.isNotEmpty(minioClientConfig.accessKeyId()) &&
                StringUtils.isNotEmpty(minioClientConfig.secretKeyId())
        ) {
            clientBuilder.credentials(minioClientConfig.accessKeyId(), minioClientConfig.secretKeyId());
        }

        if (StringUtils.isNotEmpty(minioClientConfig.endpoint())) {
            clientBuilder.endpoint(minioClientConfig.endpoint());
        }

        if (StringUtils.isNotEmpty(minioClientConfig.region())) {
            clientBuilder.region(minioClientConfig.region());
        }

        OkHttpClient customHttpClient = buildHttpClient(minioClientConfig, runContext);

        // The HTTP client must be built here rather than left to the SDK, otherwise there is no reference to
        // cancel through. Falling back to the SDK's own factory keeps timeouts, protocols, interceptors and
        // SSL_CERT_FILE/SSL_CERT_DIR handling identical to what the SDK would have built for itself.
        OkHttpClient httpClient = customHttpClient != null ? customHttpClient : Http.newDefaultClient();

        // Every path above builds a fresh HTTP client that nothing else references, so this client owns it and
        // MinioClient.close() must release its dispatcher threads and pooled connections.
        clientBuilder.httpClient(httpClient, true);

        return new CancellableClient(clientBuilder.build(), httpClient);
    }

    default MinioAsyncClient asyncClient(final RunContext runContext) throws Exception {
        MinioConnection.MinioClientConfig minioClientConfig = minioClientConfig(runContext);

        MinioAsyncClient.Builder clientBuilder = MinioAsyncClient.builder();

        if (
            StringUtils.isNotEmpty(minioClientConfig.accessKeyId()) &&
                StringUtils.isNotEmpty(minioClientConfig.secretKeyId())
        ) {
            clientBuilder.credentials(minioClientConfig.accessKeyId(), minioClientConfig.secretKeyId());
        }

        if (StringUtils.isNotEmpty(minioClientConfig.endpoint())) {
            clientBuilder.endpoint(minioClientConfig.endpoint());
        }

        if (StringUtils.isNotEmpty(minioClientConfig.region())) {
            clientBuilder.region(minioClientConfig.region());
        }

        OkHttpClient httpClient = buildHttpClient(minioClientConfig, runContext);
        if (httpClient != null) {
            // Built here and referenced by nothing else, so the MinIO client owns it and must release it on close().
            clientBuilder.httpClient(httpClient, true);
        }

        return clientBuilder.build();
    }

    private static OkHttpClient buildHttpClient(MinioConnection.MinioClientConfig config, RunContext runContext) throws Exception {
        var tlsClient = buildTlsClient(config, runContext);
        return applyProxy(tlsClient, config.proxyConfiguration(), runContext);
    }

    private static OkHttpClient applyProxy(OkHttpClient tlsClient, ProxyConfiguration proxy, RunContext runContext) throws Exception {
        if (proxy == null) {
            return tlsClient;
        }

        var rType = runContext.render(proxy.getType()).as(Proxy.Type.class).orElse(Proxy.Type.DIRECT);
        if (rType == Proxy.Type.DIRECT) {
            return tlsClient;
        }

        var rAddress = runContext.render(proxy.getAddress()).as(String.class).orElse(null);
        var rPort = runContext.render(proxy.getPort()).as(Integer.class).orElse(null);
        if (StringUtils.isBlank(rAddress) || rPort == null) {
            throw new IllegalArgumentException("Proxy 'address' and 'port' are required when the proxy type is '" + rType + "'.");
        }

        var builder = tlsClient != null ? tlsClient.newBuilder() : Http.newDefaultClient().newBuilder();
        builder.proxy(new Proxy(rType, new InetSocketAddress(rAddress, rPort)));

        // OkHttp's proxyAuthenticator only covers HTTP proxies.
        if (rType == Proxy.Type.HTTP) {
            var rUsername = runContext.render(proxy.getUsername()).as(String.class).orElse(null);
            var rPassword = runContext.render(proxy.getPassword()).as(String.class).orElse(null);
            if (rUsername != null && rPassword != null) {
                var credential = Credentials.basic(rUsername, rPassword);
                // OkHttp only sends proxy credentials up front for HTTPS tunnels; avoid a 407 round trip on plain http.
                // A network interceptor runs once per hop on the outgoing request only, so the header is never copied
                // into a followed redirect (which could otherwise leak the proxy password to the redirect target).
                builder.addNetworkInterceptor(chain ->
                {
                    var request = chain.request();
                    return chain.proceed(
                        !request.isHttps() && request.header("Proxy-Authorization") == null
                            ? request.newBuilder().header("Proxy-Authorization", credential).build()
                            : request
                    );
                });
                builder.proxyAuthenticator((route, response) ->
                // Credentials were already sent and rejected: give up instead of looping on the 407.
                response.request().header("Proxy-Authorization") != null
                    ? null
                    : response.request().newBuilder().header("Proxy-Authorization", credential).build()
                );
            }
        }

        return builder.build();
    }

    private static OkHttpClient buildTlsClient(MinioConnection.MinioClientConfig config, RunContext runContext) throws Exception {
        if (config.sslOptions() != null && runContext.render(config.sslOptions().getInsecureTrustAllCertificates()).as(Boolean.class).orElse(false)) {
            runContext.logger().warn(
                "MinIO client is configured with 'ssl.insecureTrustAllCertificates=true': TLS certificate validation " +
                    "and hostname verification are disabled. This makes the connection vulnerable to man-in-the-middle " +
                    "attacks and should only be used for local development or testing against trusted networks."
            );

            SSLContext sslContext = SSLContexts.custom()
                .loadTrustMaterial(null, (chain, authType) -> true)
                .build();

            return new OkHttpClient.Builder()
                .sslSocketFactory(sslContext.getSocketFactory(), CustomTrustManager.INSTANCE)
                .hostnameVerifier((h, s) -> true)
                .build();
        }

        if (config.clientPem() != null || config.caPem() != null) {
            return MinioClientUtils.withPemCertificate(
                config.clientPem() != null
                    ? new ByteArrayInputStream(config.clientPem().getBytes(StandardCharsets.UTF_8))
                    : null,
                config.caPem() != null
                    ? new ByteArrayInputStream(config.caPem().getBytes(StandardCharsets.UTF_8))
                    : null
            );
        }

        return null;
    }

    class CustomTrustManager implements X509TrustManager {
        static final CustomTrustManager INSTANCE = new CustomTrustManager();

        public void checkClientTrusted(java.security.cert.X509Certificate[] chain, String authType) {
        }

        public void checkServerTrusted(java.security.cert.X509Certificate[] chain, String authType) {
        }

        public java.security.cert.X509Certificate[] getAcceptedIssuers() {
            return new X509Certificate[0];
        }
    }
}

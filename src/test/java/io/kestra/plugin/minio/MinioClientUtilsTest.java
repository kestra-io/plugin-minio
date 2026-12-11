package io.kestra.plugin.minio;

import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;

import org.junit.jupiter.api.Test;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.notNullValue;

class MinioClientUtilsTest {
    @Test
    void withPemCertificate_acceptsCaPemWithoutClientPem() throws Exception {
        try (InputStream caPem = Files.newInputStream(Path.of("src/test/resources/mtls/ca-cert.pem"))) {
            assertThat(MinioClientUtils.withPemCertificate(null, caPem), notNullValue());
        }
    }
}

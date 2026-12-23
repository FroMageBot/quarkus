package io.quarkus.resteasy.reactive.server.test.stress;

import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

import java.io.IOException;
import java.io.OutputStream;
import java.lang.annotation.Annotation;
import java.lang.reflect.Type;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.WebApplicationException;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.MultivaluedMap;
import jakarta.ws.rs.ext.MessageBodyWriter;
import jakarta.ws.rs.ext.Provider;

import org.assertj.core.api.Assertions;
import org.jboss.shrinkwrap.api.ShrinkWrap;
import org.jboss.shrinkwrap.api.spec.JavaArchive;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import io.quarkus.test.QuarkusExtensionTest;
import io.smallrye.mutiny.Uni;
import io.vertx.core.Context;
import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import io.vertx.core.http.HttpClient;
import io.vertx.core.http.HttpClientOptions;
import io.vertx.core.http.HttpClientRequest;
import io.vertx.core.http.HttpMethod;
import io.vertx.core.http.HttpVersion;
import io.vertx.core.http.PoolOptions;
import io.vertx.core.http.StreamResetException;

public class DrainTest {

    private static final long RUN_TIMEOUT = System.getenv("CI") != null ? 120 : 60;

    // RST_STREAM error code REFUSED_STREAM: the server did not process the request, so it is safe to retry it.
    private static final long REFUSED_STREAM = 0x7;
    // The server releases the slot of a stream only once the operating system has accepted the last bytes of its
    // response, which can be after the client has received them and sent a new request. When the connection is kept
    // full, the server can therefore refuse a stream even though the client has not exceeded SETTINGS_MAX_CONCURRENT_STREAMS
    // (this happens on Windows, with TLS). The refused requests are retried, but not without bounds: a server that
    // refuses many requests is still a failure.
    private static final int MAX_REFUSED_RETRIES = 500;

    @RegisterExtension
    static QuarkusExtensionTest test = new QuarkusExtensionTest()
            .setArchiveProducer(() -> ShrinkWrap.create(JavaArchive.class)
                    .addClasses(MyEndpoint.class, BytesData.class, Data.class, DataBodyWriter.class)
                    .addAsResource("server-keystore.jks"))
            .overrideConfigKey("quarkus.http.ssl.certificate.key-store-file", "server-keystore.jks")
            .overrideConfigKey("quarkus.http.ssl.certificate.key-store-password", "secret");

    @Test
    void testAsyncHttp1() throws Exception {
        assertTimeoutPreemptively(Duration.ofSeconds(RUN_TIMEOUT), () -> {
            runTest("/test/bytesAsync", createHttp1Options());
        });
    }

    @Test
    void testSyncHttp1() throws Exception {
        assertTimeoutPreemptively(Duration.ofSeconds(RUN_TIMEOUT), () -> {
            runTest("/test/bytesSync", createHttp1Options());
        });
    }

    @Test
    void testAsyncHttp2() throws Exception {
        assertTimeoutPreemptively(Duration.ofSeconds(RUN_TIMEOUT), () -> {
            runTest("/test/bytesAsync", createHttp2Options());
        });
    }

    @Test
    void testSyncHttp2() throws Exception {
        assertTimeoutPreemptively(Duration.ofSeconds(RUN_TIMEOUT), () -> {
            runTest("/test/bytesSync", createHttp2Options());
        });
    }

    private void runTest(String path, HttpClientOptions options) throws Exception {
        int num = 10_000;
        Vertx vertx = Vertx.vertx();
        HttpClient client = vertx.createHttpClient(options, new PoolOptions().setHttp1MaxSize(64));
        try {
            CountDownLatch latch = new CountDownLatch(num);
            AtomicLong sum = new AtomicLong();
            AtomicReference<Throwable> failure = new AtomicReference<>();

            AtomicInteger refused = new AtomicInteger();

            // All the requests are sent from the same context: when each request gets its own context (which is the
            // case when they are created from a thread that is not a Vert.x thread), the handling of a response can
            // be scheduled after the data of its body was received, and that data is lost.
            Context context = vertx.getOrCreateContext();
            for (int i = 0; i < num; i++) {
                context.runOnContext(v -> sendRequest(client, path, refused)
                        .onSuccess(length -> {
                            sum.addAndGet(length);
                            latch.countDown();
                        })
                        .onFailure(err -> {
                            if (!failure.compareAndSet(null, err)) {
                                failure.get().addSuppressed(err);
                            }
                            latch.countDown();
                        }));
            }

            Assertions.assertThat(latch.await(RUN_TIMEOUT, TimeUnit.SECONDS)).isTrue();
            if (failure.get() != null) {
                Assertions.fail("Request failed", failure.get());
            }
            Assertions.assertThat(sum.get()).isEqualTo(1_000_000_000L);
            if (refused.get() > 0) {
                System.out.println("DrainTest: " + refused.get() + " refused streams were retried");
            }
            Assertions.assertThat(refused.get()).as("refused streams").isLessThanOrEqualTo(MAX_REFUSED_RETRIES);
        } finally {
            client.shutdown().await();
            vertx.close().await();
        }
    }

    /**
     * Sends a request and returns the length of the body of the response, retrying it when the server refuses the
     * stream.
     */
    private static Future<Long> sendRequest(HttpClient client, String path, AtomicInteger refused) {
        return client.request(HttpMethod.GET, path)
                .compose(HttpClientRequest::send)
                .compose(resp -> {
                    Promise<Long> promise = Promise.promise();
                    AtomicLong bodyLength = new AtomicLong();
                    resp.handler(buffer -> bodyLength.addAndGet(buffer.length()));
                    resp.endHandler(v -> promise.complete(bodyLength.get()));
                    resp.exceptionHandler(promise::fail);
                    return promise.future();
                })
                .recover(err -> {
                    if (err instanceof StreamResetException reset && reset.getCode() == REFUSED_STREAM
                            && refused.incrementAndGet() <= MAX_REFUSED_RETRIES) {
                        return sendRequest(client, path, refused);
                    }
                    return Future.failedFuture(err);
                });
    }

    private static HttpClientOptions createHttp1Options() {
        return new HttpClientOptions()
                .setDefaultHost("localhost")
                .setDefaultPort(8444)
                .setSsl(true)
                .setTrustAll(true);
    }

    private static HttpClientOptions createHttp2Options() {
        return new HttpClientOptions()
                .setDefaultHost("localhost")
                .setDefaultPort(8444)
                .setSsl(true)
                .setTrustAll(true)
                .setUseAlpn(true)
                .setProtocolVersion(HttpVersion.HTTP_2);
    }

    public interface Data {

        byte[] bytes();

    }

    public record BytesData(byte[] bytes) implements Data {

    }

    private static final Data DATA = new BytesData(new byte[100_000]);

    @Path("/test")
    public static class MyEndpoint {
        @GET
        @Path("bytesAsync")
        @Produces({ "application/json", "application/cbor" }) // Not really what is produced...
        public Uni<Data> getBytesAsync() {
            return Uni.createFrom().item(DATA);
        }

        @GET
        @Path("bytesSync")
        @Produces({ "application/json", "application/cbor" }) // Not really what is produced...
        public Data getBytesSync() {
            return DATA;
        }
    }

    @Provider
    @ApplicationScoped
    @Produces({ "application/json", "application/cbor" })
    public static class DataBodyWriter implements MessageBodyWriter<Data> {

        @Override
        public boolean isWriteable(Class<?> type, Type genericType, Annotation[] annotations, MediaType mediaType) {
            return Data.class.isAssignableFrom(type);
        }

        @Override
        public void writeTo(Data data, Class<?> type, Type genericType, Annotation[] annotations, MediaType mediaType,
                MultivaluedMap<String, Object> httpHeaders, OutputStream entityStream)
                throws IOException, WebApplicationException {
            entityStream.write(data.bytes());
        }

    }

}

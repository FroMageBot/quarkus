package io.quarkus.vertx.http.filters;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;
import jakarta.inject.Inject;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import io.quarkus.runtime.shutdown.ShutdownRecorder;
import io.quarkus.test.QuarkusExtensionTest;
import io.restassured.RestAssured;
import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.http.HttpClient;
import io.vertx.core.http.HttpClientOptions;
import io.vertx.core.http.HttpClientRequest;
import io.vertx.core.http.HttpMethod;
import io.vertx.core.http.HttpVersion;
import io.vertx.ext.web.Router;

// TEMPORARY probe, only for the investigation of the flakiness of GracefulShutdownFilterTest on Windows
public class GracefulShutdownRaceProbeTest {

    @RegisterExtension
    static final QuarkusExtensionTest config = new QuarkusExtensionTest()
            .withApplicationRoot((jar) -> jar.addClasses(MyBean.class))
            .overrideConfigKey("quarkus.shutdown.timeout", "30");

    @Inject
    Vertx vertx;

    @Test
    public void probe() throws Exception {
        ShutdownRecorder.runShutdown();
        AtomicInteger ok = new AtomicInteger();
        AtomicInteger failed = new AtomicInteger();
        StringBuilder reasons = new StringBuilder();
        for (int i = 0; i < 100; i++) {
            HttpClient client = vertx.createHttpClient(new HttpClientOptions()
                    .setProtocolVersion(HttpVersion.HTTP_2).setDefaultHost("localhost")
                    .setDefaultPort(RestAssured.port));
            try {
                String body = client.request(HttpMethod.GET, "/").compose(HttpClientRequest::send)
                        .compose(r -> r.body().map(Buffer::toString)).await(10, TimeUnit.SECONDS);
                if ("h2".equals(body)) {
                    ok.incrementAndGet();
                } else {
                    failed.incrementAndGet();
                    reasons.append("body=").append(body).append(' ');
                }
            } catch (Throwable t) {
                failed.incrementAndGet();
                String r = t.getClass().getSimpleName();
                if (reasons.indexOf(r) < 0) {
                    reasons.append(r).append(' ');
                }
            }
            client.close().await(5, TimeUnit.SECONDS);
        }
        System.err.println("PROBE RESULT ok=" + ok + " failed=" + failed + " reasons=" + reasons);
        org.assertj.core.api.Assertions.assertThat(failed.get()).as("failed requests, reasons: " + reasons).isZero();
    }

    @ApplicationScoped
    public static class MyBean {
        public void register(@Observes Router router) {
            router.get("/").handler(rc -> rc.response().end(rc.request().version().alpnName()));
        }
    }
}

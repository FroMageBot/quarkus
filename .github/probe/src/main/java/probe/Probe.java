package probe;

import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.http.Http2Settings;
import io.vertx.core.http.HttpClient;
import io.vertx.core.http.HttpClientOptions;
import io.vertx.core.http.HttpClientRequest;
import io.vertx.core.http.HttpMethod;
import io.vertx.core.http.HttpServer;
import io.vertx.core.http.HttpServerOptions;
import io.vertx.core.http.HttpVersion;
import io.vertx.core.http.StreamResetException;
import io.vertx.core.net.SelfSignedCertificate;

/**
 * Plain Vert.x (no Quarkus) version of what DrainTest does: many HTTP/2 requests at once on one connection against a
 * server limited to 128 concurrent streams, for each combination of server engine (multiplex or not), client engine
 * (multiplex or not) and handler (event loop or worker thread).
 * Prints one line per combination, and one line per round that had failures.
 */
public class Probe {

    static final int REQUESTS = 10_000;
    static final int ROUNDS = Integer.getInteger("rounds", 10);
    static final int RESPONSE_SIZE = 100_000;
    static final long MAX_STREAMS = 128;
    static final Buffer DATA = Buffer.buffer(new byte[RESPONSE_SIZE]);

    public static void main(String[] args) throws Exception {
        System.out.println("PROBE java=" + System.getProperty("java.version") + " os=" + System.getProperty("os.name")
                + " rounds=" + ROUNDS + " requests=" + REQUESTS);
        for (boolean serverMux : new boolean[] { true, false }) {
            for (boolean clientMux : new boolean[] { false, true }) {
                for (boolean blocking : new boolean[] { true, false }) {
                    run(serverMux, clientMux, blocking);
                }
            }
        }
        System.out.println("PROBE done");
        System.exit(0);
    }

    static void run(boolean serverMux, boolean clientMux, boolean blocking) throws Exception {
        String name = "server=" + (serverMux ? "multiplex" : "legacy") + " client=" + (clientMux ? "multiplex" : "legacy")
                + " handler=" + (blocking ? "worker" : "eventloop");
        Vertx vertx = Vertx.vertx();
        AtomicInteger appActive = new AtomicInteger();
        AtomicInteger appPeak = new AtomicInteger();
        SelfSignedCertificate cert = SelfSignedCertificate.create();
        HttpServerOptions serverOptions = new HttpServerOptions()
                .setPort(0)
                .setHost("localhost")
                .setSsl(true)
                .setUseAlpn(true)
                .setKeyCertOptions(cert.keyCertOptions())
                .setInitialSettings(new Http2Settings().setMaxConcurrentStreams(MAX_STREAMS))
                .setHttp2MultiplexImplementation(serverMux);
        HttpServer server = vertx.createHttpServer(serverOptions).requestHandler(req -> {
            appPeak.accumulateAndGet(appActive.incrementAndGet(), Math::max);
            req.response().endHandler(v -> appActive.decrementAndGet());
            if (blocking) {
                vertx.<Void> executeBlocking(() -> {
                    req.response().end(DATA);
                    return null;
                }, false);
            } else {
                req.response().end(DATA);
            }
        }).listen().await(30, TimeUnit.SECONDS);
        int port = server.actualPort();

        int roundsWithRefusals = 0;
        int roundsWithOtherFailures = 0;
        long totalRefused = 0;
        long totalOther = 0;
        for (int round = 1; round <= ROUNDS; round++) {
            HttpClient client = vertx.createHttpClient(new HttpClientOptions()
                    .setDefaultHost("localhost")
                    .setDefaultPort(port)
                    .setSsl(true)
                    .setTrustAll(true)
                    .setUseAlpn(true)
                    .setProtocolVersion(HttpVersion.HTTP_2)
                    .setHttp2MultiplexImplementation(clientMux));
            CountDownLatch latch = new CountDownLatch(REQUESTS);
            AtomicInteger ok = new AtomicInteger();
            Map<String, AtomicInteger> failures = new ConcurrentHashMap<>();
            for (int i = 0; i < REQUESTS; i++) {
                client.request(HttpMethod.GET, "/")
                        .compose(HttpClientRequest::send)
                        .compose(resp -> resp.body())
                        .onSuccess(b -> {
                            if (b.length() == RESPONSE_SIZE) {
                                ok.incrementAndGet();
                            } else {
                                failures.computeIfAbsent("wrong length " + b.length(), k -> new AtomicInteger())
                                        .incrementAndGet();
                            }
                            latch.countDown();
                        })
                        .onFailure(t -> {
                            String key = t instanceof StreamResetException r ? "RST_STREAM code " + r.getCode()
                                    : t.getClass().getSimpleName() + ": " + t.getMessage();
                            failures.computeIfAbsent(key, k -> new AtomicInteger()).incrementAndGet();
                            latch.countDown();
                        });
            }
            boolean completed = latch.await(120, TimeUnit.SECONDS);
            int refused = failures.entrySet().stream().filter(e -> e.getKey().equals("RST_STREAM code 7"))
                    .mapToInt(e -> e.getValue().get()).sum();
            int other = failures.values().stream().mapToInt(AtomicInteger::get).sum() - refused;
            if (!completed) {
                other += (int) latch.getCount();
                failures.put("timed out, requests without answer", new AtomicInteger((int) latch.getCount()));
            }
            if (refused > 0) {
                roundsWithRefusals++;
                totalRefused += refused;
            }
            if (other > 0) {
                roundsWithOtherFailures++;
                totalOther += other;
            }
            if (!failures.isEmpty()) {
                System.out.println("PROBE round " + round + " [" + name + "] ok=" + ok.get() + " failures="
                        + new TreeMap<>(failures));
            }
            client.close().await(30, TimeUnit.SECONDS);
        }
        System.out.println("PROBE RESULT [" + name + "] rounds=" + ROUNDS + " roundsWithRefusedStreams=" + roundsWithRefusals
                + " refusedStreams=" + totalRefused + " roundsWithOtherFailures=" + roundsWithOtherFailures
                + " otherFailures=" + totalOther + " serverAppPeakActiveRequests=" + appPeak.get());
        server.close().await(30, TimeUnit.SECONDS);
        vertx.close().await(30, TimeUnit.SECONDS);
    }
}

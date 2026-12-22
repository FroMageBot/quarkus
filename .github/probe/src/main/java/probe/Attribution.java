package probe;

import java.net.URI;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.security.SecureRandom;
import java.security.cert.X509Certificate;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManager;
import javax.net.ssl.X509TrustManager;

import io.netty.channel.Channel;
import io.netty.handler.codec.http2.Http2ConnectionHandler;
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
import io.vertx.core.net.impl.ConnectionBase;

/**
 * Tries to find out who is at fault when streams are refused (RST_STREAM code 7) by a server limited to 128 concurrent
 * streams:
 * <ul>
 * <li>with a cap on the number of requests the client has in flight: if streams are refused although the client has
 * far fewer streams open than the limit, the server counts streams that the client considers finished;</li>
 * <li>with the JDK HTTP client, which is not Vert.x;</li>
 * <li>by reading the number of active streams in the Netty HTTP/2 connection of the server, and comparing it with the
 * number of requests the application is handling.</li>
 * </ul>
 */
public class Attribution {

    static final int REQUESTS = 10_000;
    static final int ROUNDS = Integer.getInteger("rounds", 10);
    static final int RESPONSE_SIZE = 100_000;
    static final long MAX_STREAMS = 128;
    static final Buffer DATA = Buffer.buffer(new byte[RESPONSE_SIZE]);

    enum Client {
        VERTX_LEGACY, VERTX_MULTIPLEX, JDK
    }

    record Scenario(boolean serverMux, Client client, boolean blocking, int cap, boolean split, String netty) {
        Scenario(boolean serverMux, Client client, boolean blocking, int cap, boolean split) {
            this(serverMux, client, blocking, cap, split, null);
        }

        String name() {
            return "server=" + (netty != null ? "netty-only:" + netty : serverMux ? "multiplex" : "legacy") + " client=" + client.name().toLowerCase()
                    + " handler=" + (blocking ? "worker" : "eventloop") + " cap=" + (cap == 0 ? "none" : cap)
                    + " write=" + (split ? "write+end" : "end(buffer)") + (TLS ? "" : " cleartext") + (SEPARATE ? " separate-client-vertx" : "");
        }
    }

    // -Dframes=true: only the scenario that gets refused streams, with the HTTP/2 frames of each round recorded and
    // dumped to frames/ when the round has failures (or always with -Dframes.always=true)
    static final boolean FRAMES = Boolean.getBoolean("frames");
    static final boolean FRAMES_ALWAYS = Boolean.getBoolean("frames.always");
    // -Dprobe.tls=false: HTTP/2 over cleartext TCP (prior knowledge), to find out if TLS takes part in the problem
    static final boolean TLS = !"false".equals(System.getProperty("probe.tls"));
    static final boolean SEPARATE = Boolean.getBoolean("probe.separate");
    static FrameRecorder recorder;
    static final AtomicInteger stacks = new AtomicInteger();
    static int dumps;

    public static void main(String[] args) throws Exception {
        System.setProperty("jdk.internal.httpclient.disableHostnameVerification", "true");
        if (FRAMES) {
            recorder = FrameRecorder.install(3_000_000);
            System.out.println("PROBE java=" + System.getProperty("java.version") + " os=" + System.getProperty("os.name")
                    + " rounds=" + ROUNDS + " requests=" + REQUESTS + " (frames)");
            if (Boolean.getBoolean("netty")) {
                for (String mode : NettyServer.MODES) {
                    dumps = 0;
                    run(new Scenario(true, Client.VERTX_LEGACY, true, 0, false, mode));
                }
            } else {
                run(new Scenario(true, Client.VERTX_LEGACY, true, 0, false));
            }
            System.out.println("PROBE done");
            System.exit(0);
        }
        System.out.println("PROBE java=" + System.getProperty("java.version") + " os=" + System.getProperty("os.name")
                + " rounds=" + ROUNDS + " requests=" + REQUESTS);
        for (boolean serverMux : new boolean[] { true, false }) {
            for (int cap : new int[] { 0, 128, 120, 100, 64, 32, 8 }) {
                run(new Scenario(serverMux, Client.VERTX_LEGACY, true, cap, false));
            }
            run(new Scenario(serverMux, Client.VERTX_LEGACY, false, 0, false));
            run(new Scenario(serverMux, Client.VERTX_MULTIPLEX, true, 0, false));
            // The JDK client fails the requests that exceed the limit instead of queueing them: always cap it
            run(new Scenario(serverMux, Client.JDK, true, 120, false));
            run(new Scenario(serverMux, Client.JDK, true, 100, false));
            run(new Scenario(serverMux, Client.JDK, true, 64, false));
            run(new Scenario(serverMux, Client.JDK, false, 100, false));
        }
        // Like RESTEasy Reactive: the body is written, then the response is ended with a separate call
        // (which produces an empty DATA frame with END_STREAM)
        run(new Scenario(true, Client.VERTX_LEGACY, true, 0, true));
        run(new Scenario(true, Client.VERTX_LEGACY, true, 128, true));
        run(new Scenario(true, Client.VERTX_LEGACY, true, 100, true));
        run(new Scenario(true, Client.VERTX_LEGACY, false, 0, true));
        run(new Scenario(true, Client.VERTX_MULTIPLEX, true, 0, true));
        run(new Scenario(true, Client.VERTX_MULTIPLEX, false, 0, true));
        run(new Scenario(false, Client.VERTX_LEGACY, true, 0, true));
        System.out.println("PROBE done");
        System.exit(0);
    }

    static void run(Scenario s) throws Exception {
        Vertx vertx = Vertx.vertx();
        // -Dprobe.separate=true: the client has its own Vertx instance (own event loops), like DrainTest and Quarkus
        Vertx clientVertx = SEPARATE ? Vertx.vertx() : vertx;
        AtomicInteger appActive = new AtomicInteger();
        AtomicInteger appPeak = new AtomicInteger();
        AtomicReference<Channel> serverChannel = new AtomicReference<>();
        AtomicInteger nettyPeak = new AtomicInteger();
        AtomicInteger maxGap = new AtomicInteger();
        AtomicInteger samplesWithGap = new AtomicInteger();
        // Streams that the Vert.x client has opened and not completed yet
        AtomicInteger clientOpen = new AtomicInteger();
        SelfSignedCertificate cert = SelfSignedCertificate.create();
        HttpServerOptions serverOptions = new HttpServerOptions()
                .setPort(0)
                .setHost("localhost")
                .setSsl(TLS)
                .setUseAlpn(TLS)
                .setKeyCertOptions(cert.keyCertOptions())
                .setInitialSettings(new Http2Settings().setMaxConcurrentStreams(MAX_STREAMS))
                .setLogActivity(FRAMES)
                .setHttp2MultiplexImplementation(s.serverMux());
        HttpServer server = null;
        NettyServer nettyServer = null;
        int port;
        if (s.netty() != null) {
            nettyServer = new NettyServer();
            port = nettyServer.start(cert, (int) MAX_STREAMS, FRAMES, DATA.getBytes(), s.netty(), channel -> {
                serverChannel.set(channel);
                if (recorder != null) {
                    traceStreams(channel);
                }
            });
        } else {
            server = vertx.createHttpServer(serverOptions).requestHandler(req -> {
            appPeak.accumulateAndGet(appActive.incrementAndGet(), Math::max);
            if (req.connection() instanceof ConnectionBase c) {
                serverChannel.set(c.channel());
            }
            req.response().endHandler(v -> appActive.decrementAndGet());
            Runnable respond = () -> {
                if (s.split()) {
                    req.response().write(DATA);
                    req.response().end();
                } else {
                    req.response().end(DATA);
                }
            };
            if (s.blocking()) {
                vertx.<Void> executeBlocking(() -> {
                    respond.run();
                    return null;
                }, false);
            } else {
                respond.run();
            }
        }).connectionHandler(conn -> {
            if (recorder != null && conn instanceof ConnectionBase c) {
                traceStreams(c.channel());
            }
        }).listen().await(30, TimeUnit.SECONDS);
            port = server.actualPort();
        }


        // Sample, on the server, the number of active streams of the Netty HTTP/2 connection, and compare it with
        // the number of requests the application is handling.
        long timer = vertx.setPeriodic(2, id -> {
            int netty = nettyActiveStreams(serverChannel.get());
            if (netty >= 0) {
                nettyPeak.accumulateAndGet(netty, Math::max);
                if (s.client() != Client.JDK) {
                    // The server has more active streams than the client has open: it counts streams that the
                    // client considers completed. Small values are expected because of the sampling.
                    int gap = netty - clientOpen.get();
                    maxGap.accumulateAndGet(gap, Math::max);
                    if (gap >= 3) {
                        samplesWithGap.incrementAndGet();
                    }
                }
            }
        });

        int roundsWithRefusals = 0;
        int roundsWithOther = 0;
        long totalRefused = 0;
        long totalOther = 0;
        int maxResidual = 0;
        for (int round = 1; round <= ROUNDS; round++) {
            if (recorder != null) {
                recorder.clear();
                recorder.finalData.clear();
                stacks.set(0);
            }
            serverChannel.set(null);
            CountDownLatch latch = new CountDownLatch(REQUESTS);
            AtomicInteger ok = new AtomicInteger();
            Map<String, AtomicInteger> failures = new ConcurrentHashMap<>();
            Semaphore inFlight = new Semaphore(s.cap() == 0 ? Integer.MAX_VALUE : s.cap());
            Runnable closeClient;
            switch (s.client()) {
                case JDK -> {
                    java.net.http.HttpClient client = jdkClient();
                    HttpRequest request = HttpRequest.newBuilder(URI.create("https://localhost:" + port + "/"))
                            .version(java.net.http.HttpClient.Version.HTTP_2).GET().build();
                    for (int i = 0; i < REQUESTS; i++) {
                        inFlight.acquire();
                        client.sendAsync(request, HttpResponse.BodyHandlers.ofByteArray()).whenComplete((resp, t) -> {
                            inFlight.release();
                            if (t != null) {
                                Throwable c = t.getCause() != null ? t.getCause() : t;
                                String m = String.valueOf(c.getMessage());
                                String key = (m.toUpperCase().contains("REFUSED") || m.contains("error code 7"))
                                        ? "RST_STREAM code 7"
                                        : c.getClass().getSimpleName() + ": " + m.substring(0, Math.min(80, m.length()));
                                failures.computeIfAbsent(key, k -> new AtomicInteger()).incrementAndGet();
                            } else if (resp.body().length == RESPONSE_SIZE) {
                                ok.incrementAndGet();
                            } else {
                                failures.computeIfAbsent("wrong length", k -> new AtomicInteger()).incrementAndGet();
                            }
                            latch.countDown();
                        });
                    }
                    closeClient = () -> {
                    };
                }
                default -> {
                    HttpClient client = clientVertx.createHttpClient(new HttpClientOptions()
                            .setDefaultHost("localhost")
                            .setDefaultPort(port)
                            .setSsl(TLS)
                            .setTrustAll(true)
                            .setUseAlpn(TLS)
                            .setHttp2ClearTextUpgrade(false)
                            .setProtocolVersion(HttpVersion.HTTP_2)
                            .setLogActivity(FRAMES)
                            .setHttp2MultiplexImplementation(s.client() == Client.VERTX_MULTIPLEX));
                    for (int i = 0; i < REQUESTS; i++) {
                        inFlight.acquire();
                        AtomicBoolean opened = new AtomicBoolean();
                        client.request(HttpMethod.GET, "/")
                                .compose(request -> {
                                    opened.set(true);
                                    clientOpen.incrementAndGet();
                                    return request.send();
                                })
                                .compose(resp -> resp.body())
                                .onComplete(ar -> {
                                    if (opened.get()) {
                                        clientOpen.decrementAndGet();
                                    }
                                    inFlight.release();
                                })
                                .onSuccess(b -> {
                                    if (b.length() == RESPONSE_SIZE) {
                                        ok.incrementAndGet();
                                    } else {
                                        failures.computeIfAbsent("wrong length", k -> new AtomicInteger())
                                                .incrementAndGet();
                                    }
                                    latch.countDown();
                                })
                                .onFailure(t -> {
                                    String key = t instanceof StreamResetException r
                                            ? "RST_STREAM code " + r.getCode()
                                            : t.getClass().getSimpleName() + ": " + t.getMessage();
                                    failures.computeIfAbsent(key, k -> new AtomicInteger()).incrementAndGet();
                                    latch.countDown();
                                });
                    }
                    closeClient = () -> {
                        try {
                            client.close().await(30, TimeUnit.SECONDS);
                        } catch (Exception e) {
                            throw new RuntimeException(e);
                        }
                    };
                }
            }
            boolean completed = latch.await(120, TimeUnit.SECONDS);
            int refused = failures.getOrDefault("RST_STREAM code 7", new AtomicInteger()).get();
            int other = failures.values().stream().mapToInt(AtomicInteger::get).sum() - refused;
            if (!completed) {
                other += (int) latch.getCount();
                failures.put("timed out, requests without answer", new AtomicInteger((int) latch.getCount()));
            }
            // Once everything is answered, the server should not have any active stream left
            Thread.sleep(300);
            int residual = Math.max(0, nettyActiveStreams(serverChannel.get()));
            maxResidual = Math.max(maxResidual, residual);
            if (refused > 0) {
                roundsWithRefusals++;
                totalRefused += refused;
            }
            if (other > 0) {
                roundsWithOther++;
                totalOther += other;
            }
            if (recorder != null && (!failures.isEmpty() || FRAMES_ALWAYS) && dumps < 3) {
                dumps++;
                java.nio.file.Path file = java.nio.file.Path.of(System.getProperty("frames.dir", "frames"),
                        s.name().replaceAll("[^A-Za-z0-9]+", "_").replaceAll("^_+|_+$", "") + "-round-" + round + ".log.gz");
                recorder.dump(file, "serverPort=" + port + " round=" + round + " scenario=" + s.name() + " refused="
                        + refused + " other=" + other + " ok=" + ok.get());
                System.out.println("PROBE frames dumped to " + file + " (" + recorder.size() + " lines)");
            }
            if (!failures.isEmpty()) {
                System.out.println("PROBE round " + round + " [" + s.name() + "] ok=" + ok.get() + " failures="
                        + new TreeMap<>(failures));
            }
            closeClient.run();
        }
        System.out.println("PROBE RESULT [" + s.name() + "] roundsWithRefusedStreams=" + roundsWithRefusals + "/" + ROUNDS
                + " refusedStreams=" + totalRefused + " roundsWithOtherFailures=" + roundsWithOther
                + " otherFailures=" + totalOther + " | server: appPeakActiveRequests=" + appPeak.get()
                + " nettyPeakActiveStreams=" + nettyPeak.get() + " maxGap(netty-clientOpen)=" + maxGap.get()
                + " samplesWithGap>=3=" + samplesWithGap.get()
                + " residualActiveStreamsAfterRound=" + maxResidual);
        vertx.cancelTimer(timer);
        if (nettyServer != null) {
            nettyServer.close();
        } else {
            server.close().await(30, TimeUnit.SECONDS);
        }
        if (clientVertx != vertx) {
            clientVertx.close().await(30, TimeUnit.SECONDS);
        }
        vertx.close().await(30, TimeUnit.SECONDS);
    }

    /** Records, in the frame log, when Netty adds, activates, half closes and closes each stream of the connection. */
    static void traceStreams(Channel channel) {
        Http2ConnectionHandler handler = channel.pipeline().get(Http2ConnectionHandler.class);
        if (handler == null) {
            System.out.println("PROBE no Http2ConnectionHandler to trace the streams, pipeline=" + channel.pipeline().names());
            return;
        }
        String description = channel.toString();
        io.netty.handler.codec.http2.Http2Connection connection = handler.connection();
        connection.addListener(new io.netty.handler.codec.http2.Http2ConnectionAdapter() {
            @Override
            public void onStreamActive(io.netty.handler.codec.http2.Http2Stream stream) {
                recorder.event(description, "STREAM_ACTIVE", "streamId=" + stream.id() + " active="
                        + connection.numActiveStreams());
            }

            @Override
            public void onStreamHalfClosed(io.netty.handler.codec.http2.Http2Stream stream) {
                recorder.event(description, "STREAM_HALF_CLOSED", "streamId=" + stream.id() + " active="
                        + connection.numActiveStreams());
            }

            @Override
            public void onStreamClosed(io.netty.handler.codec.http2.Http2Stream stream) {
                Long fin = recorder.finalData.remove(Integer.toString(stream.id()));
                if (fin != null && System.nanoTime() - fin > 2_000_000L && stacks.incrementAndGet() <= 40) {
                    // the stream is closed long after its final DATA frame was logged: where is this code running from?
                    StackTraceElement[] st = Thread.currentThread().getStackTrace();
                    StringBuilder sb = new StringBuilder();
                    for (int i = 2; i < Math.min(st.length, 90); i++) {
                        sb.append(st[i].getClassName().replaceAll("^.*\\.", "")).append('.').append(st[i].getMethodName())
                                .append(':').append(st[i].getLineNumber()).append(';');
                    }
                    recorder.event(description, "STACK", "streamId=" + stream.id() + " lagUs="
                            + (System.nanoTime() - fin) / 1000 + " stack=" + sb);
                }
                recorder.event(description, "STREAM_CLOSED", "streamId=" + stream.id() + " active="
                        + connection.numActiveStreams());
            }
        });
    }

    static int nettyActiveStreams(Channel channel) {
        if (channel == null) {
            return -1;
        }
        Http2ConnectionHandler handler = channel.pipeline().get(Http2ConnectionHandler.class);
        return handler == null ? -1 : handler.connection().numActiveStreams();
    }

    static java.net.http.HttpClient jdkClient() throws Exception {
        SSLContext ctx = SSLContext.getInstance("TLS");
        ctx.init(null, new TrustManager[] { new X509TrustManager() {
            public void checkClientTrusted(X509Certificate[] chain, String authType) {
            }

            public void checkServerTrusted(X509Certificate[] chain, String authType) {
            }

            public X509Certificate[] getAcceptedIssuers() {
                return new X509Certificate[0];
            }
        } }, new SecureRandom());
        return java.net.http.HttpClient.newBuilder().sslContext(ctx).version(java.net.http.HttpClient.Version.HTTP_2)
                .build();
    }
}

package io.quarkus.resteasy.reactive.server.test.stress;

import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

import java.io.BufferedWriter;
import java.io.IOException;
import java.io.OutputStream;
import java.io.OutputStreamWriter;
import java.lang.annotation.Annotation;
import java.lang.reflect.Type;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import java.util.logging.SimpleFormatter;
import java.util.zip.GZIPOutputStream;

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
import io.vertx.core.Vertx;
import io.vertx.core.http.HttpClient;
import io.vertx.core.http.HttpClientOptions;
import io.vertx.core.http.HttpConnection;
import io.vertx.core.http.HttpMethod;
import io.vertx.core.http.HttpVersion;
import io.vertx.core.http.PoolOptions;
import io.vertx.core.http.StreamResetException;

public class DrainTest {

    private static final long RUN_TIMEOUT = System.getenv("CI") != null ? 120 : 60;

    @RegisterExtension
    static QuarkusExtensionTest test = configure(new QuarkusExtensionTest()
            .setArchiveProducer(() -> ShrinkWrap.create(JavaArchive.class)
                    .addClasses(MyEndpoint.class, BytesData.class, Data.class, DataBodyWriter.class, StreamTracer.class)
                    .addAsResource("server-keystore.jks"))
            .overrideConfigKey("quarkus.http.ssl.certificate.key-store-file", "server-keystore.jks")
            .overrideConfigKey("quarkus.http.ssl.certificate.key-store-password", "secret")
            .overrideConfigKey("quarkus.http.log-activity", "false"));

    // TEMPORARY investigation: -Ddrain.trace=false disables the recording of the HTTP/2 frames (which slows the test down
    // and hides the problem), -Ddrain.sndbuf=<bytes> sets the size of the send buffer of the sockets of the server
    private static final boolean TRACE = !"false".equals(System.getProperty("drain.trace"));
    // drain.read=body (resp.body()) or handlers (resp.handler(...) + resp.end())
    private static final String READ = System.getProperty("drain.read", "body");

    private static QuarkusExtensionTest configure(QuarkusExtensionTest extension) {
        // read the property here, TRACE is not initialized yet when the extension is created
        if (!"false".equals(System.getProperty("drain.trace"))) {
            // log the HTTP/2 frames of the server (recorded by FrameRecorder)
            extension.overrideConfigKey("quarkus.http.log-activity", "true");
        }
        String sendBuffer = System.getProperty("drain.sndbuf");
        if (sendBuffer != null && !sendBuffer.isBlank()) {
            extension.overrideConfigKey("quarkus.http.send-buffer-size", sendBuffer);
        }
        return extension;
    }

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
        if (TRACE) {
            FrameRecorder.installOnce();
            FrameRecorder.INSTANCE.clear();
        }
        Vertx vertx = Vertx.vertx();
        Diagnostics diagnostics = new Diagnostics();
        HttpClient client = vertx.httpClientBuilder()
                .with(options)
                .with(new PoolOptions().setHttp1MaxSize(64))
                .withConnectHandler(diagnostics::connected)
                .build();
        try {
            CountDownLatch latch = new CountDownLatch(num);
            AtomicLong sum = new AtomicLong();
            AtomicReference<Throwable> failure = new AtomicReference<>();

            // TEMPORARY investigation knob: maximum number of requests in flight (0 = no limit)
            int cap = Integer.getInteger("drain.cap", 0);
            Semaphore inFlight = new Semaphore(cap > 0 ? cap : Integer.MAX_VALUE);

            io.vertx.core.Context sharedContext = Boolean.getBoolean("drain.ctx") ? vertx.getOrCreateContext() : null;
            for (int i = 0; i < num; i++) {
                inFlight.acquire();
                int id = i;
                diagnostics.requestStarted(id);
                AtomicBoolean streamOpened = new AtomicBoolean();
                Runnable send = () -> client.request(HttpMethod.GET, path)
                        .compose(request -> {
                            // The request is created once the client has a stream (HTTP/2) or a connection (HTTP/1)
                            // available for it, as opposed to being queued.
                            streamOpened.set(true);
                            diagnostics.streamOpened();
                            return request.send();
                        })
                        // TEMPORARY: the body handlers used to be set in a callback that can run after the response
                        // has ended when fewer requests are in flight (IllegalStateException: Response already ended)
                        .compose(resp -> {
                            diagnostics.responseHeaders(resp);
                            if ("handlers".equals(READ)) {
                                AtomicLong received = new AtomicLong();
                                resp.handler(chunk -> received.addAndGet(chunk.length()));
                                return resp.end().map(v -> received.get());
                            }
                            return resp.body().map(buffer -> (long) buffer.length());
                        })
                        .onComplete(ar -> {
                            if (streamOpened.get()) {
                                diagnostics.streamClosed();
                            }
                            inFlight.release();
                        })
                        .onSuccess(length -> {
                            diagnostics.requestSucceeded();
                            if (length != 100_000L) {
                                diagnostics.shortResponse(id, length);
                            }
                            sum.addAndGet(length);
                            latch.countDown();
                        })
                        .onFailure(err -> {
                            diagnostics.requestFailed(id, err);
                            if (!failure.compareAndSet(null, err)) {
                                failure.get().addSuppressed(err);
                            }
                            latch.countDown();
                        });
                // TEMPORARY: drain.ctx=true starts all the requests from the same Vert.x context, instead of one new
                // context per request (the requests are created from a thread that is not a Vert.x thread)
                if (sharedContext != null) {
                    sharedContext.runOnContext(v -> send.run());
                } else {
                    send.run();
                }
            }

            boolean completed = latch.await(RUN_TIMEOUT, TimeUnit.SECONDS);
            if (!completed || failure.get() != null || sum.get() != 1_000_000_000L
                    || Boolean.getBoolean("drain.frames.always")) {
                FrameRecorder.INSTANCE.dump(path.replace('/', '_') + "-" + System.nanoTime() / 1_000_000 + ".log.gz",
                        "serverPort=" + SERVER_PORT + " path=" + path + " completed=" + completed + " sum=" + sum.get()
                                + " failure="
                                + failure.get());
            }
            if (!completed || failure.get() != null || sum.get() != 1_000_000_000L) {
                // The events are printed first, so that they are available even if the assertions below are not enough
                // to understand the failure.
                System.err.println(diagnostics.report());
            }
            Assertions.assertThat(completed).isTrue();
            if (failure.get() != null) {
                Assertions.fail("Request failed", failure.get());
            }
            Assertions.assertThat(sum.get()).isEqualTo(1_000_000_000L);
        } finally {
            client.shutdown().await();
            vertx.close().await();
        }
    }

    /**
     * TEMPORARY investigation: keeps in memory the HTTP/2 frames logged by Netty (client and server), see
     * .github/probe/analyze.py
     */
    static class FrameRecorder extends Handler {

        static final String LOGGER = "io.netty.handler.codec.http2.Http2FrameLogger";
        static final FrameRecorder INSTANCE = new FrameRecorder();
        static Logger strongReference;
        static int dumps;

        private final ArrayDeque<String> lines = new ArrayDeque<>();
        private final SimpleFormatter formatter = new SimpleFormatter();
        /** When the final DATA frame of each stream was logged. */
        final java.util.concurrent.ConcurrentHashMap<String, Long> finalData = new java.util.concurrent.ConcurrentHashMap<>();
        final java.util.concurrent.atomic.AtomicInteger stacks = new java.util.concurrent.atomic.AtomicInteger();

        void event(String channelDescription, String type, String details) {
            String line = System.nanoTime() + "\t" + Thread.currentThread().getName() + "#" + Thread.currentThread().getId()
                    + "\t" + channelDescription + " OUTBOUND " + type + ": " + details;
            synchronized (lines) {
                if (lines.size() >= 2_500_000) {
                    lines.pollFirst();
                }
                lines.addLast(line);
            }
        }

        static synchronized void installOnce() {
            if (strongReference == null) {
                strongReference = Logger.getLogger(LOGGER);
                strongReference.setUseParentHandlers(false);
                strongReference.setLevel(Level.ALL);
                strongReference.addHandler(INSTANCE);
            }
        }

        @Override
        public void publish(LogRecord record) {
            String message = formatter.formatMessage(record);
            int bytes = message.indexOf(" bytes=");
            if (bytes > 0) {
                message = message.substring(0, bytes);
            }
            long now = System.nanoTime();
            if (message.contains("OUTBOUND DATA") && message.contains("endStream=true")) {
                int i = message.indexOf("streamId=");
                if (i > 0) {
                    finalData.put(message.substring(i + 9, message.indexOf(' ', i)), now);
                }
            }
            String line = now + "\t" + Thread.currentThread().getName() + "#" + Thread.currentThread().getId() + "\t" + message;
            synchronized (lines) {
                if (lines.size() >= 2_500_000) {
                    lines.pollFirst();
                }
                lines.addLast(line);
            }
        }

        void clear() {
            synchronized (lines) {
                lines.clear();
            }
            finalData.clear();
            stacks.set(0);
        }

        void dump(String name, String meta) throws IOException {
            synchronized (FrameRecorder.class) {
                if (dumps++ >= 1) {
                    return;
                }
            }
            java.nio.file.Path file = java.nio.file.Path.of("target", "drain-frames", name);
            Files.createDirectories(file.getParent());
            try (BufferedWriter w = new BufferedWriter(new OutputStreamWriter(
                    new GZIPOutputStream(Files.newOutputStream(file)), StandardCharsets.UTF_8))) {
                w.write("META\t" + meta + "\n");
                synchronized (lines) {
                    for (String l : lines) {
                        w.write(l);
                        w.write('\n');
                    }
                }
            }
            System.err.println("DrainTest frames dumped to " + file + " (" + lines.size() + " lines)");
        }

        @Override
        public void flush() {
        }

        @Override
        public void close() {
        }
    }

    /**
     * Records what happens on the client side, to be able to tell in which order things fail and why when a request
     * fails. Nothing is printed when the test passes.
     * <p>
     * The first failures are what matters: they show how many requests were in flight, what the server announced as
     * {@code SETTINGS_MAX_CONCURRENT_STREAMS} at that time, and whether the connection had received a GOAWAY or was
     * closed before.
     */
    private static class Diagnostics {

        private static final int MAX_EVENTS = 200;

        private final long start = System.nanoTime();
        private final Queue<String> events = new ConcurrentLinkedQueue<>();
        private final AtomicInteger eventCount = new AtomicInteger();
        private final AtomicInteger started = new AtomicInteger();
        private final AtomicInteger succeeded = new AtomicInteger();
        private final AtomicInteger failed = new AtomicInteger();
        private final AtomicInteger peakPending = new AtomicInteger();
        // Streams the client actually opened and has not completed yet, not counting the requests it queued
        private final AtomicInteger activeStreams = new AtomicInteger();
        private final AtomicInteger peakActiveStreams = new AtomicInteger();
        private volatile HttpConnection lastConnection;

        void connected(HttpConnection connection) {
            lastConnection = connection;
            record("connection opened: " + connection.remoteAddress() + ", remote settings at connect: "
                    + remoteSettings(connection));
            if (supportsSettings(connection)) {
                connection.remoteSettingsHandler(settings -> record("remote settings received (started=" + started.get()
                        + ", pending=" + pending() + "): " + settings));
                connection.goAwayHandler(goAway -> record("GOAWAY received (errorCode=" + goAway.getErrorCode()
                        + ", lastStreamId=" + goAway.getLastStreamId() + ", pending=" + pending() + ")"));
                connection.shutdownHandler(v -> record("connection shutdown (pending=" + pending() + ")"));
            }
            connection.exceptionHandler(t -> record("connection exception (pending=" + pending() + "): " + t));
            connection.closeHandler(v -> record("connection closed (pending=" + pending() + ")"));
        }

        private static boolean supportsSettings(HttpConnection connection) {
            try {
                connection.remoteSettings();
                return true;
            } catch (UnsupportedOperationException e) {
                // HTTP/1.x connections don't support SETTINGS
                return false;
            }
        }

        private static String remoteSettings(HttpConnection connection) {
            return supportsSettings(connection) ? String.valueOf(connection.remoteSettings()) : "n/a (HTTP/1.x)";
        }

        void requestStarted(int id) {
            started.incrementAndGet();
            peakPending.accumulateAndGet(pending(), Math::max);
        }

        void streamOpened() {
            peakActiveStreams.accumulateAndGet(activeStreams.incrementAndGet(), Math::max);
        }

        void streamClosed() {
            activeStreams.decrementAndGet();
        }

        private final AtomicInteger shortResponses = new AtomicInteger();
        private final Queue<String> shortResponseEvents = new ConcurrentLinkedQueue<>();

        void responseHeaders(io.vertx.core.http.HttpClientResponse resp) {
            // nothing to record: the lengths are checked when the response ends
        }

        void shortResponse(int id, long length) {
            if (shortResponses.incrementAndGet() <= 30) {
                shortResponseEvents.add("request " + id + " got " + length + " bytes instead of 100000, on thread "
                        + Thread.currentThread().getName());
            }
        }

        void requestSucceeded() {
            succeeded.incrementAndGet();
        }

        void requestFailed(int id, Throwable t) {
            int count = failed.incrementAndGet();
            if (count <= 20) {
                String code = t instanceof StreamResetException reset ? " (RST_STREAM code " + reset.getCode() + ")" : "";
                record("request #" + id + " failed" + code + " [started=" + started.get() + ", succeeded=" + succeeded.get()
                        + ", failed=" + count + ", pending=" + pending() + ", active streams=" + activeStreams.get()
                        + ", peak active streams=" + peakActiveStreams.get() + "]: " + t);
            }
        }

        private int pending() {
            // Not exact, as the counters are not read atomically, but good enough to see the order of magnitude.
            return started.get() - succeeded.get() - failed.get();
        }

        private void record(String message) {
            if (eventCount.incrementAndGet() <= MAX_EVENTS) {
                events.add(String.format("[+%6d ms] [%s] %s", (System.nanoTime() - start) / 1_000_000,
                        Thread.currentThread().getName(), message));
            }
        }

        String report() {
            StringBuilder sb = new StringBuilder("DrainTest diagnostics: short responses=").append(shortResponses.get())
                    .append(", read=").append(READ).append(", started=").append(started.get())
                    .append(", succeeded=").append(succeeded.get())
                    .append(", failed=").append(failed.get())
                    .append(", peak pending requests when sending=").append(peakPending.get())
                    .append(", peak active streams=").append(peakActiveStreams.get());
            HttpConnection connection = lastConnection;
            if (connection != null) {
                sb.append(", last connection remote settings=").append(remoteSettings(connection));
            }
            sb.append(System.lineSeparator());
            events.forEach(e -> sb.append("  ").append(e).append(System.lineSeparator()));
            if (eventCount.get() > MAX_EVENTS) {
                sb.append("  ... ").append(eventCount.get() - MAX_EVENTS).append(" more events not recorded");
            }
            shortResponseEvents.forEach(e -> sb.append("\n  ").append(e));
            return sb.toString();
        }
    }

    private static HttpClientOptions createHttp1Options() {
        return new HttpClientOptions()
                .setDefaultHost("localhost")
                .setDefaultPort(8444)
                .setSsl(true)
                .setTrustAll(true);
    }

    // TEMPORARY investigation: -Ddrain.tls=false speaks HTTP/2 over cleartext TCP (prior knowledge) to the HTTP port
    private static final boolean TLS = !"false".equals(System.getProperty("drain.tls"));
    private static final int SERVER_PORT = TLS ? 8444 : 8081;

    private static HttpClientOptions createHttp2Options() {
        return new HttpClientOptions()
                .setDefaultHost("localhost")
                .setDefaultPort(SERVER_PORT)
                .setSsl(TLS)
                .setTrustAll(true)
                .setUseAlpn(TLS)
                .setHttp2ClearTextUpgrade(false)
                .setLogActivity(TRACE)
                .setProtocolVersion(HttpVersion.HTTP_2)
                // The server and the clients of Quarkus use the multiplex implementation by default
                // (quarkus.vertx.use-http2-multiplex-implementation): use the same here instead of the
                // implementation that Vert.x uses when it is not configured.
                .setHttp2MultiplexImplementation(Boolean.getBoolean("drain.mux"));
    }

    public interface Data {

        byte[] bytes();

    }

    public record BytesData(byte[] bytes) implements Data {

    }

    private static final Data DATA = new BytesData(new byte[100_000]);

    /**
     * TEMPORARY investigation: records, in the log of the frames, when Netty adds and closes each stream of the connections
     * of the server, and the stack trace of the streams that are closed long after their final DATA frame was written.
     */
    @ApplicationScoped
    public static class StreamTracer {

        private final java.util.Set<Object> traced = java.util.concurrent.ConcurrentHashMap.newKeySet();

        public void init(@jakarta.enterprise.event.Observes io.vertx.ext.web.Router router) {
            if ("false".equals(System.getProperty("drain.trace"))) {
                return;
            }
            router.route().order(-1000).handler(ctx -> {
                HttpConnection connection = ctx.request().connection();
                if (connection instanceof io.vertx.core.net.impl.ConnectionBase base && traced.add(base)) {
                    trace(base.channel());
                }
                ctx.next();
            });
        }

        private void trace(io.netty.channel.Channel channel) {
            io.netty.handler.codec.http2.Http2ConnectionHandler handler = channel.pipeline()
                    .get(io.netty.handler.codec.http2.Http2ConnectionHandler.class);
            if (handler == null) {
                System.err.println("DrainTest: no Http2ConnectionHandler to trace the streams");
                return;
            }
            String description = channel.toString();
            io.netty.handler.codec.http2.Http2Connection connection = handler.connection();
            FrameRecorder recorder = FrameRecorder.INSTANCE;
            connection.addListener(new io.netty.handler.codec.http2.Http2ConnectionAdapter() {
                @Override
                public void onStreamActive(io.netty.handler.codec.http2.Http2Stream stream) {
                    recorder.event(description, "STREAM_ACTIVE", "streamId=" + stream.id() + " active="
                            + connection.numActiveStreams());
                }

                @Override
                public void onStreamClosed(io.netty.handler.codec.http2.Http2Stream stream) {
                    Long fin = recorder.finalData.remove(Integer.toString(stream.id()));
                    if (fin != null && System.nanoTime() - fin > 2_000_000L && recorder.stacks.incrementAndGet() <= 40) {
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
    }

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

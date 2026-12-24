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
                    .addClasses(MyEndpoint.class, BytesData.class, Data.class, DataBodyWriter.class, StreamTracer.class,
                            Trace.class)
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
        Trace.reset();
        HttpClient client = vertx.httpClientBuilder().with(options).with(new PoolOptions().setHttp1MaxSize(64))
                .withConnectHandler(connection -> {
                    try {
                        connection.remoteSettingsHandler(settings -> Trace.settingsReceived());
                        Trace.connected(Long.parseLong(connection.remoteSettings().toString()
                                .replaceAll("(?s).*maxConcurrentStreams\\D*(\\d+).*", "$1")));
                    } catch (UnsupportedOperationException e) {
                        // HTTP/1.x
                    }
                }).build();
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
            Trace.report();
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
        long[] opened = new long[2];
        HttpClientRequest[] req = new HttpClientRequest[1];
        return client.request(HttpMethod.GET, path)
                .compose(request -> {
                    opened[0] = System.nanoTime();
                    req[0] = request;
                    Trace.clientOpened();
                    return request.send();
                })
                .compose(resp -> {
                    Promise<Long> promise = Promise.promise();
                    AtomicLong bodyLength = new AtomicLong();
                    resp.handler(buffer -> bodyLength.addAndGet(buffer.length()));
                    resp.endHandler(v -> {
                        Trace.clientEnded(req[0].streamId());
                        promise.complete(bodyLength.get());
                    });
                    resp.exceptionHandler(promise::fail);
                    return promise.future();
                })
                .recover(err -> {
                    if (err instanceof StreamResetException reset && reset.getCode() == REFUSED_STREAM) {
                        Trace.refused(opened[0], req[0] == null ? -1 : req[0].streamId());
                    }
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

    /**
     * TEMPORARY investigation: client and server are in the same JVM, so System.nanoTime() can be compared.
     */
    public static class Trace {
        static final int N = 40_000;
        static final java.util.concurrent.atomic.AtomicLongArray clientEnd = new java.util.concurrent.atomic.AtomicLongArray(N);
        static final java.util.concurrent.atomic.AtomicLongArray serverClosed = new java.util.concurrent.atomic.AtomicLongArray(
                N);
        static final java.util.concurrent.atomic.AtomicLongArray serverActive = new java.util.concurrent.atomic.AtomicLongArray(
                N);
        static final AtomicInteger clientOpen = new AtomicInteger();
        static volatile long settingsAt;
        static volatile long connectedAt;
        static volatile long connectedLimit;
        static final java.util.concurrent.ConcurrentLinkedQueue<String> refusals = new java.util.concurrent.ConcurrentLinkedQueue<>();
        static final AtomicInteger refusalCount = new AtomicInteger();
        // samples of the server connection, taken on its event loop every millisecond
        static final int S = 400_000;
        static final long[] sampleTime = new long[S];
        static final int[] sampleActive = new int[S];
        static final int[] sampleEntries = new int[S];
        static final long[] samplePending = new long[S];
        static final boolean[] sampleWritable = new boolean[S];
        static volatile int samples;
        // one record per read of the server socket, taken right before the HTTP/2 codec decodes the bytes
        static volatile int epoch;
        static final int R = 600_000;
        static final long[] readTime = new long[R];
        static final int[] readActive = new int[R];
        static final int[] readEntries = new int[R];
        static final long[] readPending = new long[R];
        static final int[] readBytes = new int[R];
        static volatile int reads;
        // one record per write to the socket of the server (the encrypted buffers produced by the TLS handler)
        static final int C = 600_000;
        static final long[] cipherIssued = new long[C];
        static final long[] cipherDone = new long[C];
        static final int[] cipherSize = new int[C];
        // 1 if the write was completed by a retry of the flush (the socket had not accepted all of it the first time)
        static final byte[] cipherRetry = new byte[C];
        static volatile int ciphers;

        static void reset() {
            epoch++;
            reads = 0;
            ciphers = 0;
            for (int i = 0; i < N; i++) {
                clientEnd.set(i, 0);
                serverClosed.set(i, 0);
                serverActive.set(i, 0);
            }
            clientOpen.set(0);
            settingsAt = 0;
            connectedAt = System.nanoTime();
            refusals.clear();
            refusalCount.set(0);
            samples = 0;
        }

        static void connected(long limitAtConnect) {
            connectedAt = System.nanoTime();
            connectedLimit = limitAtConnect;
        }

        static void settingsReceived() {
            if (settingsAt == 0) {
                settingsAt = System.nanoTime();
            }
        }

        static void clientOpened() {
            clientOpen.incrementAndGet();
        }

        static void clientEnded(long streamId) {
            clientOpen.decrementAndGet();
            if (streamId > 0 && streamId / 2 < N) {
                clientEnd.set((int) (streamId / 2), System.nanoTime());
            }
        }

        static void refused(long openedAt, long streamId) {
            long now = System.nanoTime();
            int n = refusalCount.incrementAndGet();
            if (n > 40) {
                return;
            }
            int idx = -1;
            for (int i = Math.min(samples, S) - 1; i >= 0; i--) {
                if (sampleTime[i] <= now) {
                    idx = i;
                    break;
                }
            }
            // the reads of the server socket between the moment the client opened the stream and now
            int n0 = Math.min(reads, R);
            int best = -1;
            int maxActive = -1;
            StringBuilder window = new StringBuilder();
            int shown = 0;
            for (int i = n0 - 1; i >= 0 && readTime[i] >= openedAt - 1_000_000L; i--) {
                if (readTime[i] <= now) {
                    maxActive = Math.max(maxActive, readActive[i]);
                    if (best < 0 || readActive[i] > readActive[best]) {
                        best = i;
                    }
                    if (shown++ < 4) {
                        window.append(" [read ").append((readTime[i] - openedAt) / 1000).append("us after open: ")
                                .append(readBytes[i]).append(" bytes, active=").append(readActive[i])
                                .append(" outboundEntries=").append(readEntries[i]).append(" pendingBytes=")
                                .append(readPending[i]).append("]");
                    }
                }
            }
            String server = "server reads in the window: " + shown + ", max active streams=" + maxActive + window;
            refusals.add("refused stream " + streamId + " (client opened it " + (now - openedAt) / 1000
                    + "us earlier, " + (openedAt - connectedAt) / 1_000_000 + " ms after connect): client open streams="
                    + clientOpen.get() + "; " + server);
            clientOpen.decrementAndGet();
        }

        // true if the stack shows that flush0 was called by the selector (writable event) or by the flush task of Netty,
        // and not by a flush that was requested by a handler
        static boolean isRetryFlush() {
            return StackWalker.getInstance().walk(fr -> {
                java.util.List<StackWalker.StackFrame> frames = fr.limit(40).toList();
                int i = 0;
                while (i < frames.size() && !frames.get(i).getMethodName().equals("flush0")) {
                    i++;
                }
                while (i < frames.size() && frames.get(i).getMethodName().equals("flush0")) {
                    i++;
                }
                if (i >= frames.size()) {
                    return false;
                }
                StackWalker.StackFrame caller = frames.get(i);
                return caller.getMethodName().equals("forceFlush")
                        || caller.getClassName().endsWith("AbstractNioByteChannel$1");
            });
        }

        // which write released each stream that was released after the client had received its whole response
        static void reportCiphers(StringBuilder sb) {
            int n = Math.min(ciphers, C);
            if (n == 0) {
                return;
            }
            int[] perCipher = new int[n];
            int[] cipherOf = new int[N];
            java.util.Arrays.fill(cipherOf, -1);
            long maxGap = 0;
            int closedStreams = 0;
            for (int id = 0; id < N; id++) {
                long closed = serverClosed.get(id);
                if (closed == 0) {
                    continue;
                }
                closedStreams++;
                // the write that completed closest to the moment the stream was closed
                int lo = 0, hi = n - 1;
                while (lo < hi) {
                    int mid = (lo + hi) >>> 1;
                    if (cipherDone[mid] < closed) {
                        lo = mid + 1;
                    } else {
                        hi = mid;
                    }
                }
                int best = lo;
                if (lo > 0 && Math.abs(cipherDone[lo - 1] - closed) < Math.abs(cipherDone[lo] - closed)) {
                    best = lo - 1;
                }
                cipherOf[id] = best;
                perCipher[best]++;
            }
            int late = 0, inFlight = 0, tied = 0, shared = 0, lateRetry = 0, allRetry = 0;
            for (int i = 0; i < n; i++) {
                allRetry += cipherRetry[i];
            }
            java.util.ArrayList<Integer> sharing = new java.util.ArrayList<>();
            java.util.ArrayList<Integer> sizes = new java.util.ArrayList<>();
            java.util.ArrayList<Long> gaps = new java.util.ArrayList<>();
            java.util.ArrayList<Long> inFlightFor = new java.util.ArrayList<>();
            for (int id = 0; id < N; id++) {
                long ce = clientEnd.get(id), closed = serverClosed.get(id);
                if (ce == 0 || closed == 0 || closed <= ce || cipherOf[id] < 0) {
                    continue;
                }
                late++;
                int j = cipherOf[id];
                lateRetry += cipherRetry[j];
                long gap = Math.abs(closed - cipherDone[j]);
                gaps.add(gap);
                if (gap < 200_000L) {
                    tied++;
                }
                // the write was handed to the socket before the client finished the stream, and was not complete yet
                if (cipherIssued[j] < ce && cipherDone[j] > ce) {
                    inFlight++;
                    inFlightFor.add(cipherDone[j] - ce);
                }
                sharing.add(perCipher[j]);
                sizes.add(cipherSize[j]);
                if (perCipher[j] > 1) {
                    shared++;
                }
            }
            sb.append("\n  encrypted writes to the socket: ").append(n).append(", streams closed: ").append(closedStreams)
                    .append("\n  of the ").append(late).append(" streams released after the client had the whole response: ")
                    .append(tied).append(" were closed within 200us of the completion of a socket write; ")
                    .append(inFlight)
                    .append(" were in a write that had been handed to the socket before the client finished the stream and that completed after; ")
                    .append(shared).append(" shared that write with at least one other stream")
                    .append("\n  writes completed by a retry of the flush (partial write): ").append(allRetry).append(" of ")
                    .append(n)
                    .append(" writes; ").append(lateRetry).append(" of the ").append(late)
                    .append(" late streams were released by such a write");
            if (!sharing.isEmpty()) {
                java.util.Collections.sort(sharing);
                java.util.Collections.sort(sizes);
                java.util.Collections.sort(inFlightFor);
                sb.append("\n  streams released by the same write: median ").append(sharing.get(sharing.size() / 2))
                        .append(", max ")
                        .append(sharing.get(sharing.size() - 1)).append("; size of that write: median ")
                        .append(sizes.get(sizes.size() / 2)).append(" bytes, max ").append(sizes.get(sizes.size() - 1));
                if (!inFlightFor.isEmpty()) {
                    sb.append("; in the socket for a further ").append(inFlightFor.get(inFlightFor.size() / 2) / 1000)
                            .append("us (median) after the client had finished");
                }
            }
        }

        static void report() {
            StringBuilder sb = new StringBuilder("DrainTest trace: refusals=" + refusalCount.get()
                    + ", limit announced at connect=" + connectedLimit + ", samples=" + samples);
            refusals.forEach(r -> sb.append("\n  ").append(r));
            // how long after the client got the end of the response the server released the slot
            int late = 0, total = 0;
            long max = 0;
            long[] lags = new long[N];
            for (int i = 0; i < N; i++) {
                long c = clientEnd.get(i), s = serverClosed.get(i);
                if (c != 0 && s != 0) {
                    total++;
                    long lag = s - c;
                    if (lag > 0) {
                        lags[late++] = lag;
                        max = Math.max(max, lag);
                    }
                }
            }
            java.util.Arrays.sort(lags, 0, late);
            sb.append("\n  streams whose slot was released after the client had the whole response: ").append(late)
                    .append(" of ").append(total);
            if (late > 0) {
                sb.append(" (median ").append(lags[late / 2] / 1000).append("us, p99 ").append(lags[(int) (late * 0.99)] / 1000)
                        .append("us, max ").append(max / 1000).append("us)");
            }
            // outbound buffer when the server is at the limit
            int atLimit = 0, atLimitWithPending = 0, atLimitWritableFalse = 0;
            for (int i = 0; i < Math.min(samples, S); i++) {
                if (sampleActive[i] >= 128) {
                    atLimit++;
                    if (samplePending[i] > 0) {
                        atLimitWithPending++;
                    }
                    if (!sampleWritable[i]) {
                        atLimitWritableFalse++;
                    }
                }
            }
            sb.append("\n  samples with the server at 128 active streams: ").append(atLimit)
                    .append(", of which with bytes pending in the outbound buffer: ")
                    .append(atLimitWithPending).append(", not writable: ").append(atLimitWritableFalse);
            reportCiphers(sb);
            int rd = Math.min(reads, R), full = 0, fullPending = 0, hist[] = new int[4];
            for (int i = 0; i < rd; i++) {
                if (readActive[i] >= 128) {
                    full++;
                    if (readPending[i] > 0) {
                        fullPending++;
                    }
                }
            }
            sb.append("\n  socket reads: ").append(rd).append(", reads that found 128 active streams: ").append(full)
                    .append(", of which with bytes pending in the outbound buffer: ").append(fullPending);
            System.out.println(sb);
        }
    }

    @ApplicationScoped
    public static class StreamTracer {

        private final java.util.Set<Object> traced = java.util.concurrent.ConcurrentHashMap.newKeySet();

        public void init(@jakarta.enterprise.event.Observes io.vertx.ext.web.Router router) {
            router.route().order(-1000).handler(ctx -> {
                io.vertx.core.http.HttpConnection connection = ctx.request().connection();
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
                return;
            }
            io.netty.handler.codec.http2.Http2Connection connection = handler.connection();
            int myEpoch = Trace.epoch;
            String codecName = channel.pipeline().context(handler).name();
            channel.pipeline().addBefore(codecName, "drain-read-tracer", new io.netty.channel.ChannelInboundHandlerAdapter() {
                @Override
                public void channelRead(io.netty.channel.ChannelHandlerContext ctx, Object msg) throws Exception {
                    int i = Trace.reads;
                    if (myEpoch == Trace.epoch && i < Trace.R) {
                        io.netty.channel.ChannelOutboundBuffer out = channel.unsafe().outboundBuffer();
                        Trace.readTime[i] = System.nanoTime();
                        Trace.readActive[i] = connection.numActiveStreams();
                        Trace.readEntries[i] = out == null ? -1 : out.size();
                        Trace.readPending[i] = out == null ? -1 : out.totalPendingWriteBytes();
                        Trace.readBytes[i] = msg instanceof io.netty.buffer.ByteBuf b ? b.readableBytes() : -1;
                        Trace.reads = i + 1;
                    }
                    super.channelRead(ctx, msg);
                }
            });
            io.netty.handler.ssl.SslHandler ssl = channel.pipeline().get(io.netty.handler.ssl.SslHandler.class);
            if (ssl != null) {
                channel.pipeline().addBefore(channel.pipeline().context(ssl).name(), "drain-cipher-tracer",
                        new io.netty.channel.ChannelOutboundHandlerAdapter() {
                            @Override
                            public void write(io.netty.channel.ChannelHandlerContext ctx, Object msg,
                                    io.netty.channel.ChannelPromise promise) throws Exception {
                                if (myEpoch == Trace.epoch && msg instanceof io.netty.buffer.ByteBuf b
                                        && Trace.ciphers < Trace.C) {
                                    int i = Trace.ciphers++;
                                    Trace.cipherIssued[i] = System.nanoTime();
                                    Trace.cipherSize[i] = b.readableBytes();
                                    // the writes complete in the order they were issued
                                    promise.addListener(f -> {
                                        Trace.cipherDone[i] = System.nanoTime();
                                        // completed by the selector (writable event) or by the flush task that Netty
                                        // schedules after a partial write, as opposed to by the flush that issued it
                                        Trace.cipherRetry[i] = (byte) (Trace.isRetryFlush() ? 1 : 0);
                                    });
                                }
                                super.write(ctx, msg, promise);
                            }
                        });
            }
            connection.addListener(new io.netty.handler.codec.http2.Http2ConnectionAdapter() {
                @Override
                public void onStreamClosed(io.netty.handler.codec.http2.Http2Stream stream) {
                    int id = stream.id();
                    if (id / 2 < Trace.N) {
                        Trace.serverClosed.set(id / 2, System.nanoTime());
                    }
                }
            });
            channel.eventLoop().scheduleAtFixedRate(() -> {
                int i = Trace.samples;
                if (myEpoch == Trace.epoch && i < Trace.S) {
                    io.netty.channel.ChannelOutboundBuffer out = channel.unsafe().outboundBuffer();
                    Trace.sampleTime[i] = System.nanoTime();
                    Trace.sampleActive[i] = connection.numActiveStreams();
                    Trace.sampleEntries[i] = out == null ? -1 : out.size();
                    Trace.samplePending[i] = out == null ? -1 : out.totalPendingWriteBytes();
                    Trace.sampleWritable[i] = channel.isWritable();
                    Trace.samples = i + 1;
                }
            }, 1, 1, TimeUnit.MILLISECONDS);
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

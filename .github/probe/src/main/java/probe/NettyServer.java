package probe;

import java.io.File;
import java.util.function.Consumer;

import io.netty.bootstrap.ServerBootstrap;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.MultiThreadIoEventLoopGroup;
import io.netty.channel.nio.NioIoHandler;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.handler.codec.http2.DefaultHttp2DataFrame;
import io.netty.handler.codec.http2.DefaultHttp2Headers;
import io.netty.handler.codec.http2.DefaultHttp2HeadersFrame;
import io.netty.handler.codec.http2.Http2FrameCodec;
import io.netty.handler.codec.http2.Http2FrameCodecBuilder;
import io.netty.handler.codec.http2.Http2FrameLogger;
import io.netty.handler.codec.http2.Http2HeadersFrame;
import io.netty.handler.codec.http2.Http2MultiplexHandler;
import io.netty.handler.codec.http2.Http2Settings;
import io.netty.handler.logging.LogLevel;
import io.netty.handler.ssl.ApplicationProtocolConfig;
import io.netty.handler.ssl.ApplicationProtocolNames;
import io.netty.handler.ssl.ApplicationProtocolNegotiationHandler;
import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslContextBuilder;
import io.netty.handler.ssl.SslProvider;
import io.vertx.core.net.SelfSignedCertificate;

/**
 * An HTTP/2 server with Netty only (no Vert.x): the multiplex codec of Netty, a response of 100000 bytes in one DATA frame
 * with END_STREAM, and the same limit of concurrent streams as the other servers of the probe.
 */
final class NettyServer implements AutoCloseable {

    private final EventLoopGroup group = new MultiThreadIoEventLoopGroup(NioIoHandler.newFactory());
    private Channel server;

    /**
     * How the response is written (the way Vert.x does it is "headers-flush, data, worker"): "same-flush" writes the
     * HEADERS and the DATA and flushes once; "headers-flush" flushes the HEADERS and then writes and flushes the DATA;
     * the "-worker" variants do it from another thread than the event loop of the connection.
     */
    static final String[] MODES = System.getProperty("netty.modes",
            "same-flush,headers-flush,same-flush-worker,headers-flush-worker").split(",");

    private final java.util.concurrent.ExecutorService workers = java.util.concurrent.Executors.newFixedThreadPool(4);

    int start(SelfSignedCertificate cert, int maxStreams, boolean logFrames, byte[] body, String modeName,
            Consumer<Channel> onConnection) throws Exception {
        // "uniform-": the byte distributor that Vert.x uses for its multiplex codec, instead of the default of Netty
        String mode = modeName;
        // "nodelay-": TCP_NODELAY, which Vert.x enables by default (Netty does not)
        boolean nodelay = mode.startsWith("nodelay-");
        if (nodelay) {
            mode = mode.substring("nodelay-".length());
        }
        boolean uniform = mode.startsWith("uniform-");
        if (uniform) {
            mode = mode.substring("uniform-".length());
        }
        boolean headersFlush = mode.startsWith("headers-flush");
        boolean worker = mode.endsWith("-worker");
        SslContext ssl = SslContextBuilder.forServer(new File(cert.certificatePath()), new File(cert.privateKeyPath()))
                .sslProvider(SslProvider.JDK)
                .applicationProtocolConfig(new ApplicationProtocolConfig(ApplicationProtocolConfig.Protocol.ALPN,
                        ApplicationProtocolConfig.SelectorFailureBehavior.NO_ADVERTISE,
                        ApplicationProtocolConfig.SelectedListenerFailureBehavior.ACCEPT,
                        ApplicationProtocolNames.HTTP_2))
                .build();
        server = new ServerBootstrap().group(group).channel(NioServerSocketChannel.class)
                .childHandler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel ch) {
                        ch.pipeline().addLast(ssl.newHandler(ch.alloc()));
                        ch.pipeline().addLast(new ApplicationProtocolNegotiationHandler(ApplicationProtocolNames.HTTP_2) {
                            @Override
                            protected void configurePipeline(ChannelHandlerContext ctx, String protocol) {
                                Http2FrameCodecBuilder builder = uniform ? new UniformBuilder()
                                        : Http2FrameCodecBuilder.forServer();
                                builder.initialSettings(Http2Settings.defaultSettings().maxConcurrentStreams(maxStreams));
                                if (logFrames) {
                                    builder.frameLogger(new Http2FrameLogger(LogLevel.DEBUG));
                                }
                                Http2FrameCodec codec = builder.build();
                                ctx.pipeline().addLast(codec);
                                ctx.pipeline().addLast(new Http2MultiplexHandler(new ChannelInitializer<Channel>() {
                                    @Override
                                    protected void initChannel(Channel child) {
                                        child.pipeline().addLast(new ChannelInboundHandlerAdapter() {
                                            @Override
                                            public void channelRead(ChannelHandlerContext c, Object msg) {
                                                if (msg instanceof Http2HeadersFrame) {
                                                    Runnable respond = () -> {
                                                        DefaultHttp2HeadersFrame headers = new DefaultHttp2HeadersFrame(
                                                                new DefaultHttp2Headers().status("200").setInt("content-length",
                                                                        body.length));
                                                        if (headersFlush) {
                                                            c.writeAndFlush(headers);
                                                        } else {
                                                            c.write(headers);
                                                        }
                                                        c.writeAndFlush(new DefaultHttp2DataFrame(
                                                                Unpooled.wrappedBuffer(body), true));
                                                    };
                                                    if (worker) {
                                                        workers.execute(respond);
                                                    } else {
                                                        respond.run();
                                                    }
                                                }
                                            }
                                        });
                                    }
                                }));
                                onConnection.accept(ctx.channel());
                            }
                        });
                    }
                }).childOption(io.netty.channel.ChannelOption.TCP_NODELAY, nodelay).bind("localhost", 0).sync().channel();
        return ((java.net.InetSocketAddress) server.localAddress()).getPort();
    }

    /** The codec builder of Vert.x (Http2CustomFrameCodecBuilder) without the rest: only its byte distributor. */
    static final class UniformBuilder extends Http2FrameCodecBuilder {

        @Override
        public boolean isServer() {
            return true;
        }

        @Override
        public Http2FrameCodec build() {
            io.netty.handler.codec.http2.Http2Connection connection = new io.netty.handler.codec.http2.DefaultHttp2Connection(
                    true, maxReservedStreams());
            io.netty.handler.codec.http2.StreamByteDistributor distributor = new io.netty.handler.codec.http2.UniformStreamByteDistributor(
                    connection);
            connection.remote().flowController(
                    new io.netty.handler.codec.http2.DefaultHttp2RemoteFlowController(connection, distributor));
            connection(connection);
            return super.build();
        }
    }

    @Override
    public void close() throws Exception {
        server.close().sync();
        workers.shutdownNow();
        group.shutdownGracefully(0, 1, java.util.concurrent.TimeUnit.SECONDS).sync();
    }
}

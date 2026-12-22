package probe;

import java.io.BufferedWriter;
import java.io.IOException;
import java.io.OutputStreamWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import java.util.logging.SimpleFormatter;
import java.util.zip.GZIPOutputStream;

/**
 * Keeps in memory the HTTP/2 frames logged by Netty (client and server of this JVM), in the order in which they were
 * logged, with a timestamp and the name of the thread. Format of a line: nanoTime, tab, thread, tab, Netty message.
 */
public class FrameRecorder extends Handler {

    static final String LOGGER = "io.netty.handler.codec.http2.Http2FrameLogger";

    /** When the final DATA frame of each stream was logged (the server side: the only one that sends DATA). */
    final java.util.concurrent.ConcurrentHashMap<String, Long> finalData = new java.util.concurrent.ConcurrentHashMap<>();

    private final int max;
    private final ArrayDeque<String> lines = new ArrayDeque<>();
    private final SimpleFormatter formatter = new SimpleFormatter();

    public FrameRecorder(int max) {
        this.max = max;
    }

    // JUL keeps its loggers weakly: keep a strong reference so that the handler is not lost
    private static Logger strongReference;

    /** Must be called before the HTTP/2 connections are created. */
    public static FrameRecorder install(int max) {
        FrameRecorder recorder = new FrameRecorder(max);
        Logger logger = Logger.getLogger(LOGGER);
        strongReference = logger;
        System.out.println("PROBE netty logger factory: "
                + io.netty.util.internal.logging.InternalLoggerFactory.getDefaultFactory().getClass().getName());
        logger.setUseParentHandlers(false);
        logger.setLevel(Level.ALL);
        logger.addHandler(recorder);
        return recorder;
    }

    @Override
    public void publish(LogRecord record) {
        String message = formatter.formatMessage(record);
        int bytes = message.indexOf(" bytes=");
        if (bytes > 0) {
            // the content of the DATA frames is not needed
            message = message.substring(0, bytes);
        }
        long now = System.nanoTime();
        if (message.contains("OUTBOUND DATA") && message.contains("endStream=true")) {
            int i = message.indexOf("streamId=");
            if (i > 0) {
                finalData.put(message.substring(i + 9, message.indexOf(' ', i)), now);
            }
        }
        String line = now + "\t" + Thread.currentThread().getName() + "\t" + message;
        synchronized (lines) {
            if (lines.size() >= max) {
                lines.pollFirst();
            }
            lines.addLast(line);
        }
    }

    /** Adds an event that is not a frame (for example the lifecycle of a stream) in the same log, in order. */
    public void event(String channelDescription, String type, String details) {
        String line = System.nanoTime() + "\t" + Thread.currentThread().getName() + "\t" + channelDescription
                + " OUTBOUND " + type + ": " + details;
        synchronized (lines) {
            if (lines.size() >= max) {
                lines.pollFirst();
            }
            lines.addLast(line);
        }
    }

    public void clear() {
        synchronized (lines) {
            lines.clear();
        }
    }

    public int size() {
        synchronized (lines) {
            return lines.size();
        }
    }

    public void dump(Path file, String meta) throws IOException {
        Files.createDirectories(file.toAbsolutePath().getParent());
        try (BufferedWriter w = new BufferedWriter(
                new OutputStreamWriter(new GZIPOutputStream(Files.newOutputStream(file)), StandardCharsets.UTF_8))) {
            w.write("META\t" + meta + "\n");
            synchronized (lines) {
                for (String l : lines) {
                    w.write(l);
                    w.write('\n');
                }
            }
        }
    }

    @Override
    public void flush() {
    }

    @Override
    public void close() {
    }
}

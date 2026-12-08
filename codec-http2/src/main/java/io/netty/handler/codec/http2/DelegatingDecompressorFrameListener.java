/*
 * Copyright 2014 The Netty Project
 *
 * The Netty Project licenses this file to you under the Apache License, version 2.0 (the
 * "License"); you may not use this file except in compliance with the License. You may obtain a
 * copy of the License at:
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software distributed under the License
 * is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
 * or implied. See the License for the specific language governing permissions and limitations under
 * the License.
 */
package io.netty.handler.codec.http2;

import com.aayushatharva.brotli4j.decoder.DecoderJNI;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.ByteToMessageDecoder;
import io.netty.handler.codec.compression.Brotli;
import io.netty.handler.codec.compression.DecompressionException;
import io.netty.handler.codec.compression.JZlibDecoder;
import io.netty.handler.codec.compression.JdkZlibDecoder;
import io.netty.handler.codec.compression.ZlibCodecFactory;
import io.netty.handler.codec.compression.ZlibDecoder;
import io.netty.handler.codec.compression.ZlibWrapper;
import io.netty.util.internal.PlatformDependent;
import io.netty.util.internal.SystemPropertyUtil;
import io.netty.util.internal.UnstableApi;

import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.util.List;

import static io.netty.handler.codec.http.HttpHeaderNames.CONTENT_ENCODING;
import static io.netty.handler.codec.http.HttpHeaderNames.CONTENT_LENGTH;
import static io.netty.handler.codec.http.HttpHeaderValues.BR;
import static io.netty.handler.codec.http.HttpHeaderValues.DEFLATE;
import static io.netty.handler.codec.http.HttpHeaderValues.GZIP;
import static io.netty.handler.codec.http.HttpHeaderValues.IDENTITY;
import static io.netty.handler.codec.http.HttpHeaderValues.X_DEFLATE;
import static io.netty.handler.codec.http.HttpHeaderValues.X_GZIP;
import static io.netty.handler.codec.http2.Http2Error.INTERNAL_ERROR;
import static io.netty.handler.codec.http2.Http2Exception.streamError;
import static io.netty.util.internal.ObjectUtil.checkNotNull;
import static io.netty.util.internal.ObjectUtil.checkPositiveOrZero;

/**
 * An HTTP2 frame listener that will decompress data frames according to the {@code content-encoding} header for each
 * stream. The decompression provided by this class will be applied to the data for the entire stream.
 */
@UnstableApi
public class DelegatingDecompressorFrameListener extends Http2FrameListenerDecorator {

    /**
     * The maximum number of compressed bytes that are written into the decompressor at once. The amount of data that
     * a decompressor can produce in a single decode step is bounded by the size of its input (deflate can expand a
     * single byte to at most ~1032 bytes), so feeding the content of a {@code DATA} frame in small slices ensures that
     * a small but highly compressed frame is never inflated into memory all at once. Every decompressed chunk is handed
     * to the listener before the next slice is decompressed.
     */
    private static final int MAX_COMPRESSED_BYTES_PER_WRITE = 128;

    // Same default as used by ZlibCodecFactory to choose between the JDK and the JZlib based zlib decoder.
    private static final boolean NO_JDK_ZLIB_DECODER = SystemPropertyUtil.getBoolean("io.netty.noJdkZlibDecoder",
            PlatformDependent.javaVersion() < 7);

    private final Http2Connection connection;
    private final boolean strict;
    private boolean flowControllerInitialized;
    private final Http2Connection.PropertyKey propertyKey;
    private final int maxAllocation;

    public DelegatingDecompressorFrameListener(Http2Connection connection, Http2FrameListener listener) {
        this(connection, listener, true, 0);
    }

    /**
     * Create a new instance.
     *
     * @param connection    the {@link Http2Connection}.
     * @param listener      the {@link Http2FrameListener} to delegate to.
     * @param maxAllocation maximum size of the decompressed content of a stream. Must be &gt;= 0.
     *                      If zero, maximum size is not limited.
     */
    public DelegatingDecompressorFrameListener(Http2Connection connection, Http2FrameListener listener,
                                               int maxAllocation) {
        this(connection, listener, true, maxAllocation);
    }

    public DelegatingDecompressorFrameListener(Http2Connection connection, Http2FrameListener listener,
                    boolean strict) {
        this(connection, listener, strict, 0);
    }

    /**
     * Create a new instance.
     *
     * @param connection    the {@link Http2Connection}.
     * @param listener      the {@link Http2FrameListener} to delegate to.
     * @param strict        if {@code true}, {@code deflate} is only decoded as ZLIB, otherwise ZLIB or raw deflate.
     * @param maxAllocation maximum size of the decompressed content of a stream. Must be &gt;= 0.
     *                      If zero, maximum size is not limited.
     */
    public DelegatingDecompressorFrameListener(Http2Connection connection, Http2FrameListener listener,
                    boolean strict, int maxAllocation) {
        super(listener);
        this.connection = connection;
        this.strict = strict;
        this.maxAllocation = checkPositiveOrZero(maxAllocation, "maxAllocation");

        propertyKey = connection.newKey();
        connection.addListener(new Http2ConnectionAdapter() {
            @Override
            public void onStreamRemoved(Http2Stream stream) {
                final Http2Decompressor decompressor = decompressor(stream);
                if (decompressor != null) {
                    decompressor.cleanup();
                }
            }
        });
    }

    @Override
    public int onDataRead(ChannelHandlerContext ctx, int streamId, ByteBuf data, int padding, boolean endOfStream)
            throws Http2Exception {
        final Http2Stream stream = connection.stream(streamId);
        final Http2Decompressor decompressor = decompressor(stream);
        if (decompressor == null) {
            // The decompressor may be null if no compatible encoding type was found in this stream's headers
            return listener.onDataRead(ctx, streamId, data, padding, endOfStream);
        }
        return decompressor.decompress(ctx, stream, data, padding, endOfStream);
    }

    @Override
    public void onHeadersRead(ChannelHandlerContext ctx, int streamId, Http2Headers headers, int padding,
                    boolean endStream) throws Http2Exception {
        initDecompressor(ctx, streamId, headers, endStream);
        listener.onHeadersRead(ctx, streamId, headers, padding, endStream);
    }

    @Override
    public void onHeadersRead(ChannelHandlerContext ctx, int streamId, Http2Headers headers, int streamDependency,
                    short weight, boolean exclusive, int padding, boolean endStream) throws Http2Exception {
        initDecompressor(ctx, streamId, headers, endStream);
        listener.onHeadersRead(ctx, streamId, headers, streamDependency, weight, exclusive, padding, endStream);
    }

    /**
     * Returns a new {@link EmbeddedChannel} that decodes the HTTP2 message content encoded in the specified
     * {@code contentEncoding}.
     *
     * @param contentEncoding the value of the {@code content-encoding} header
     * @return a new {@link ByteToMessageDecoder} if the specified encoding is supported. {@code null} otherwise
     *         (alternatively, you can throw a {@link Http2Exception} to block unknown encoding).
     * @throws Http2Exception If the specified encoding is not supported and warrants an exception
     */
    protected EmbeddedChannel newContentDecompressor(final ChannelHandlerContext ctx, CharSequence contentEncoding)
            throws Http2Exception {
        if (GZIP.contentEqualsIgnoreCase(contentEncoding) || X_GZIP.contentEqualsIgnoreCase(contentEncoding)) {
            return newDecompressorChannel(ctx, newZlibDecoder(ZlibWrapper.GZIP, maxAllocation));
        }
        if (DEFLATE.contentEqualsIgnoreCase(contentEncoding) || X_DEFLATE.contentEqualsIgnoreCase(contentEncoding)) {
            final ZlibWrapper wrapper = strict ? ZlibWrapper.ZLIB : ZlibWrapper.ZLIB_OR_NONE;
            // To be strict, 'deflate' means ZLIB, but some servers were not implemented correctly.
            return newDecompressorChannel(ctx, newZlibDecoder(wrapper, maxAllocation));
        }
        if (Brotli.isAvailable() && BR.contentEqualsIgnoreCase(contentEncoding)) {
            return newDecompressorChannel(ctx, new StreamingBrotliDecoder(maxAllocation));
        }
        // 'identity' or unsupported
        return null;
    }

    /**
     * Returns a new {@link ZlibDecoder} for the given {@link ZlibWrapper}. If {@code maxAllocation > 0} the decoder
     * will never use a decompression buffer that is bigger than {@code maxAllocation}, so a single highly compressed
     * {@code DATA} frame can not be inflated into an unbounded buffer before the {@link DecompressionLimiter} is able
     * to enforce the limit. {@link ZlibCodecFactory} lacks a {@code maxAllocation} overload in this version, so the
     * decoder implementation is chosen the same way as it does.
     */
    private static ZlibDecoder newZlibDecoder(ZlibWrapper wrapper, int maxAllocation) {
        if (maxAllocation == 0) {
            return ZlibCodecFactory.newZlibDecoder(wrapper);
        }
        if (PlatformDependent.javaVersion() < 7 || NO_JDK_ZLIB_DECODER) {
            return new JZlibDecoder(wrapper, maxAllocation);
        }
        return new JdkZlibDecoder(wrapper, true, maxAllocation);
    }

    /**
     * Build the per-stream {@link EmbeddedChannel} that performs decompression. When {@code maxAllocation > 0} a
     * {@link DecompressionLimiter} is appended after the decoder so the total decompressed output is bounded,
     * mirroring the {@code maxAllocation} enforcement performed by the standalone compression decoders but kept
     * self-contained within this module (so it does not depend on a patched {@code netty-codec}).
     */
    private EmbeddedChannel newDecompressorChannel(final ChannelHandlerContext ctx, ChannelHandler decoder) {
        if (maxAllocation > 0) {
            return new EmbeddedChannel(ctx.channel().id(), ctx.channel().metadata().hasDisconnect(),
                    ctx.channel().config(), decoder, new DecompressionLimiter(maxAllocation));
        }
        return new EmbeddedChannel(ctx.channel().id(), ctx.channel().metadata().hasDisconnect(),
                ctx.channel().config(), decoder);
    }

    /**
     * Returns the expected content encoding of the decoded content. This getMethod returns {@code "identity"} by
     * default, which is the case for most decompressors.
     *
     * @param contentEncoding the value of the {@code content-encoding} header
     * @return the expected content encoding of the new content.
     * @throws Http2Exception if the {@code contentEncoding} is not supported and warrants an exception
     */
    protected CharSequence getTargetContentEncoding(@SuppressWarnings("UnusedParameters") CharSequence contentEncoding)
                    throws Http2Exception {
        return IDENTITY;
    }

    /**
     * Checks if a new decompressor object is needed for the stream identified by {@code streamId}.
     * This method will modify the {@code content-encoding} header contained in {@code headers}.
     *
     * @param ctx The context
     * @param streamId The identifier for the headers inside {@code headers}
     * @param headers Object representing headers which have been read
     * @param endOfStream Indicates if the stream has ended
     * @throws Http2Exception If the {@code content-encoding} is not supported
     */
    private void initDecompressor(ChannelHandlerContext ctx, int streamId, Http2Headers headers, boolean endOfStream)
            throws Http2Exception {
        final Http2Stream stream = connection.stream(streamId);
        if (stream == null) {
            return;
        }

        Http2Decompressor decompressor = decompressor(stream);
        if (decompressor == null && !endOfStream) {
            // Determine the content encoding.
            CharSequence contentEncoding = headers.get(CONTENT_ENCODING);
            if (contentEncoding == null) {
                contentEncoding = IDENTITY;
            }
            final EmbeddedChannel channel = newContentDecompressor(ctx, contentEncoding);
            if (channel != null) {
                decompressor = new Http2Decompressor(channel, connection, listener);
                stream.setProperty(propertyKey, decompressor);
                // Decode the content and remove or replace the existing headers
                // so that the message looks like a decoded message.
                CharSequence targetContentEncoding = getTargetContentEncoding(contentEncoding);
                if (IDENTITY.contentEqualsIgnoreCase(targetContentEncoding)) {
                    headers.remove(CONTENT_ENCODING);
                } else {
                    headers.set(CONTENT_ENCODING, targetContentEncoding);
                }
            }
        }

        if (decompressor != null) {
            // The content length will be for the compressed data. Since we will decompress the data
            // this content-length will not be correct. Instead of queuing messages or delaying sending
            // header frames just remove the content-length header.
            headers.remove(CONTENT_LENGTH);

            // The first time that we initialize a decompressor, decorate the local flow controller to
            // properly convert consumed bytes.
            if (!flowControllerInitialized) {
                flowControllerInitialized = true;
                connection.local().flowController(new ConsumedBytesConverter(connection.local().flowController()));
            }
        }
    }

    Http2Decompressor decompressor(Http2Stream stream) {
        return stream == null ? null : (Http2Decompressor) stream.getProperty(propertyKey);
    }

    /**
     * Inbound handler appended after the decoder inside the per-stream decompression {@link EmbeddedChannel}.
     * It tracks the cumulative number of decompressed bytes and fails the stream once {@code maxAllocation} is
     * exceeded. The resulting {@link DecompressionException} is surfaced by {@link EmbeddedChannel#writeInbound}
     * and turned into a stream error by {@link DelegatingDecompressorFrameListener#onDataRead}; any output the
     * decoder still emits afterwards is
     * released without being forwarded, so no more than {@code maxAllocation} decompressed bytes ever reach the
     * delegate listener. The bound is enforced without modifying (or depending on a patched) {@code netty-codec}.
     */
    private static final class DecompressionLimiter extends ChannelInboundHandlerAdapter {
        private final int maxAllocation;
        private long totalOutputBytes;
        private boolean limitExceeded;

        DecompressionLimiter(int maxAllocation) {
            this.maxAllocation = maxAllocation;
        }

        @Override
        public void channelRead(ChannelHandlerContext ctx, Object msg) throws Exception {
            if (msg instanceof ByteBuf) {
                if (limitExceeded) {
                    // The limit was already breached and the stream is being failed. Just discard whatever the
                    // decoder still emits: throwing again for every remaining chunk would not change the outcome
                    // and would only amplify the amount of logged exceptions.
                    ((ByteBuf) msg).release();
                    return;
                }
                totalOutputBytes += ((ByteBuf) msg).readableBytes();
                if (totalOutputBytes > maxAllocation) {
                    limitExceeded = true;
                    ((ByteBuf) msg).release();
                    throw new DecompressionException(
                            "Decompression buffer has reached maximum size: " + maxAllocation);
                }
            }
            ctx.fireChannelRead(msg);
        }
    }

    /**
     * A decorator around the local flow controller that converts consumed bytes from uncompressed to compressed.
     */
    private final class ConsumedBytesConverter implements Http2LocalFlowController {
        private final Http2LocalFlowController flowController;

        ConsumedBytesConverter(Http2LocalFlowController flowController) {
            this.flowController = checkNotNull(flowController, "flowController");
        }

        @Override
        public Http2LocalFlowController frameWriter(Http2FrameWriter frameWriter) {
            return flowController.frameWriter(frameWriter);
        }

        @Override
        public void channelHandlerContext(ChannelHandlerContext ctx) throws Http2Exception {
            flowController.channelHandlerContext(ctx);
        }

        @Override
        public void initialWindowSize(int newWindowSize) throws Http2Exception {
            flowController.initialWindowSize(newWindowSize);
        }

        @Override
        public int initialWindowSize() {
            return flowController.initialWindowSize();
        }

        @Override
        public int windowSize(Http2Stream stream) {
            return flowController.windowSize(stream);
        }

        @Override
        public void incrementWindowSize(Http2Stream stream, int delta) throws Http2Exception {
            flowController.incrementWindowSize(stream, delta);
        }

        @Override
        public void receiveFlowControlledFrame(Http2Stream stream, ByteBuf data, int padding,
                boolean endOfStream) throws Http2Exception {
            flowController.receiveFlowControlledFrame(stream, data, padding, endOfStream);
        }

        @Override
        public boolean consumeBytes(Http2Stream stream, int numBytes) throws Http2Exception {
            Http2Decompressor decompressor = decompressor(stream);
            if (decompressor != null) {
                // Convert the decompressed bytes to compressed (on the wire) bytes.
                numBytes = decompressor.consumeBytes(stream.id(), numBytes);
            }
            try {
                return flowController.consumeBytes(stream, numBytes);
            } catch (Http2Exception e) {
                throw e;
            } catch (Throwable t) {
                // The stream should be closed at this point. We have already changed our state tracking the compressed
                // bytes, and there is no guarantee we can recover if the underlying flow controller throws.
                throw streamError(stream.id(), INTERNAL_ERROR, t, "Error while returning bytes to flow control window");
            }
        }

        @Override
        public int unconsumedBytes(Http2Stream stream) {
            return flowController.unconsumedBytes(stream);
        }

        @Override
        public int initialWindowSize(Http2Stream stream) {
            return flowController.initialWindowSize(stream);
        }
    }

    /**
     * Provides the state for stream {@code DATA} frame decompression.
     */
    private static final class Http2Decompressor {
        private final EmbeddedChannel decompressor;

        private int compressed;
        private int decompressed;
        private Http2Stream stream;
        private int padding;
        private boolean dataDecompressed;
        private ChannelHandlerContext targetCtx;

        Http2Decompressor(EmbeddedChannel decompressor,
                          final Http2Connection connection, final Http2FrameListener listener) {
            this.decompressor = decompressor;
            this.decompressor.pipeline().addLast(new ChannelInboundHandlerAdapter() {
                @Override
                public void channelRead(ChannelHandlerContext ctx, Object msg) throws Exception {
                    ByteBuf buf = (ByteBuf) msg;
                    if (!buf.isReadable()) {
                        buf.release();
                        return;
                    }
                    try {
                        // Also take padding into account.
                        incrementDecompressedBytes(padding);

                        incrementDecompressedBytes(buf.readableBytes());
                        // Immediately return the bytes back to the flow controller. ConsumedBytesConverter will
                        // convert from the decompressed amount which the user knows about to the compressed amount
                        // which flow control knows about.
                        connection.local().flowController().consumeBytes(stream,
                                listener.onDataRead(targetCtx, stream.id(), buf, padding, false));
                        padding = 0; // Padding is only communicated once on the first iteration.

                        dataDecompressed = true;
                    } finally {
                        buf.release();
                    }
                }

                @Override
                public void channelInactive(ChannelHandlerContext ctx) throws Exception {
                    listener.onDataRead(targetCtx, stream.id(), Unpooled.EMPTY_BUFFER, padding, true);
                }
            });
        }

        /**
         * Release remaining content from the {@link EmbeddedChannel}.
         */
        void cleanup() {
            decompressor.finishAndReleaseAll();
        }

        int decompress(ChannelHandlerContext ctx, Http2Stream stream, ByteBuf data, int padding, boolean endOfStream)
                throws Http2Exception {
            final int compressedBytes = data.readableBytes() + padding;
            incrementCompressedBytes(compressedBytes);
            try {
                this.stream = stream;
                this.padding = padding;
                this.dataDecompressed = false;
                this.targetCtx = ctx;

                if (!decompressor.isOpen()) {
                    // Directly throw an exception in this case which we will handle in the catch block below.
                    // This is required as otherwise it will impossible for us to know if the used EmbeddedChannel
                    // did throw because it was closed already or because of other reasons. We need this knowledge
                    // to know if we need to call data.release() ourselves after it was retained or not. This is
                    // needed as EmbeddedChannel will not release the buffer if it throws because it was not open.
                    // This mimics what EmbeddedChannel will throw.
                    throw new ClosedChannelException();
                }
                // Write the compressed bytes in slices of at most MAX_COMPRESSED_BYTES_PER_WRITE bytes. This bounds the
                // amount of data each decode step can produce, and every decompressed chunk is handed to the listener
                // and released before the next slice is decompressed.
                do {
                    // use a retained slice here as it will be released after its written to the channel
                    decompressor.writeInbound(
                            data.readRetainedSlice(Math.min(data.readableBytes(), MAX_COMPRESSED_BYTES_PER_WRITE)));
                } while (data.isReadable());
                if (endOfStream) {
                    decompressor.finish();

                    if (!dataDecompressed) {
                        // No new decompressed data was extracted from the compressed data. This means the application
                        // could not be provided with data and thus could not return how many bytes were processed.
                        // We will assume there is more data coming which will complete the decompression block.
                        // To allow for more data we return all bytes to the flow control window (so the peer can
                        // send more data).
                        incrementDecompressedBytes(compressedBytes);
                        return compressedBytes;
                    }
                }
                // We consume bytes each time we call the listener to ensure if multiple frames are decompressed
                // that the bytes are accounted for immediately. Otherwise the user may see an inconsistent state of
                // flow control.
                return 0;
            } catch (Throwable t) {
                // Http2Exception might be thrown by writeInbound(...) or finish().
                if (t instanceof Http2Exception) {
                    throw (Http2Exception) t;
                }
                throw streamError(stream.id(), INTERNAL_ERROR, t,
                        "Decompressor error detected while delegating data read on streamId %d", stream.id());
            }
        }
        /**
         * Increment the number of bytes received prior to doing any decompression.
         */
        private void incrementCompressedBytes(int delta) {
            assert delta >= 0;
            compressed += delta;
        }

        /**
         * Increment the number of bytes after the decompression process.
         */
        private void incrementDecompressedBytes(int delta) {
            assert delta >= 0;
            decompressed += delta;
        }

        /**
         * Determines the ratio between {@code numBytes} and {@link Http2Decompressor#decompressed}.
         * This ratio is used to decrement {@link Http2Decompressor#decompressed} and
         * {@link Http2Decompressor#compressed}.
         * @param streamId the stream ID
         * @param decompressedBytes The number of post-decompressed bytes to return to flow control
         * @return The number of pre-decompressed bytes that have been consumed.
         */
        int consumeBytes(int streamId, int decompressedBytes) throws Http2Exception {
            checkPositiveOrZero(decompressedBytes, "decompressedBytes");
            if (decompressed - decompressedBytes < 0) {
                throw streamError(streamId, INTERNAL_ERROR,
                        "Attempting to return too many bytes for stream %d. decompressed: %d " +
                                "decompressedBytes: %d", streamId, decompressed, decompressedBytes);
            }
            double consumedRatio = decompressedBytes / (double) decompressed;
            int consumedCompressed = Math.min(compressed, (int) Math.ceil(compressed * consumedRatio));
            if (compressed - consumedCompressed < 0) {
                throw streamError(streamId, INTERNAL_ERROR,
                        "overflow when converting decompressed bytes to compressed bytes for stream %d." +
                                "decompressedBytes: %d decompressed: %d compressed: %d consumedCompressed: %d",
                        streamId, decompressedBytes, decompressed, compressed, consumedCompressed);
            }
            decompressed -= decompressedBytes;
            compressed -= consumedCompressed;

            return consumedCompressed;
        }
    }

    /**
     * Decompresses a {@link ByteBuf} encoded with the brotli format like
     * {@link io.netty.handler.codec.compression.BrotliDecoder} does, but forwards the decompressed data through the
     * pipeline as soon as it is available instead of collecting all the output of the given input first. As a few
     * bytes of brotli input can expand to many megabytes, the output is forwarded in chunks of at most
     * {@link #MAX_FORWARDED_CHUNK_SIZE} bytes.
     * <p>
     * If {@code maxAllocation > 0} the stream is failed as soon as the decompressed output would exceed
     * {@code maxAllocation}: every chunk produced by the native decoder is checked against the remaining budget
     * <strong>before</strong> it is copied to a {@link ByteBuf}, so no more than {@code maxAllocation} decompressed
     * bytes are ever allocated for a stream.
     * <p>
     * This must only be used if {@link Brotli#isAvailable()} returns {@code true}.
     */
    private static final class StreamingBrotliDecoder extends ByteToMessageDecoder {
        private static final int INPUT_BUFFER_SIZE = 8 * 1024;
        private static final int MAX_FORWARDED_CHUNK_SIZE = 64 * 1024;

        private final int maxAllocation;
        private DecoderJNI.Wrapper decoder;
        private long produced;
        private boolean destroyed;
        private boolean pulledSinceLastPush;

        StreamingBrotliDecoder(int maxAllocation) {
            this.maxAllocation = maxAllocation;
        }

        @Override
        public void handlerAdded(ChannelHandlerContext ctx) throws Exception {
            decoder = new DecoderJNI.Wrapper(INPUT_BUFFER_SIZE);
        }

        @Override
        protected void decode(ChannelHandlerContext ctx, ByteBuf in, List<Object> out) throws Exception {
            if (destroyed) {
                // Skip data received after finished.
                in.skipBytes(in.readableBytes());
                return;
            }

            if (!in.isReadable()) {
                return;
            }

            try {
                decompress(ctx, in);
            } catch (Exception e) {
                destroy();
                throw e;
            }
        }

        private void decompress(ChannelHandlerContext ctx, ByteBuf input) {
            for (;;) {
                final DecoderJNI.Status status = decoder.getStatus();
                if (status == DecoderJNI.Status.DONE) {
                    destroy();
                    return;
                }
                if (status == DecoderJNI.Status.OK) {
                    push(0);
                } else if (status == DecoderJNI.Status.NEEDS_MORE_INPUT) {
                    if (decoder.hasOutput()) {
                        if (!forwardOutput(ctx)) {
                            return;
                        }
                        // The status was updated by the pull, check it again.
                        continue;
                    }

                    if (!input.isReadable()) {
                        if (pulledSinceLastPush) {
                            // After a pull the decoder reports NEEDS_MORE_INPUT as soon as all pushed input was
                            // consumed, even if it can still produce output from its internal state (for example a
                            // long back-reference). Resume the decoding to drain it.
                            push(0);
                            continue;
                        }
                        return;
                    }

                    ByteBuffer decoderInputBuffer = decoder.getInputBuffer();
                    decoderInputBuffer.clear();
                    int readBytes = readBytes(input, decoderInputBuffer);
                    push(readBytes);
                } else if (status == DecoderJNI.Status.NEEDS_MORE_OUTPUT) {
                    if (!forwardOutput(ctx)) {
                        return;
                    }
                } else {
                    throw new DecompressionException("Brotli stream corrupted");
                }
            }
        }

        /**
         * Forwards the output which is currently available in the native decoder through the pipeline.
         *
         * @return {@code false} if the decoder was destroyed while the output was forwarded (because the channel was
         *         closed while the output was processed), {@code true} otherwise.
         */
        private boolean forwardOutput(ChannelHandlerContext ctx) {
            ByteBuffer nativeBuffer = decoder.pull();
            pulledSinceLastPush = true;
            if (maxAllocation > 0) {
                produced += nativeBuffer.remaining();
                if (produced > maxAllocation) {
                    // Fail before the output is copied to the heap.
                    throw new DecompressionException(
                            "Decompression buffer has reached maximum size: " + maxAllocation);
                }
            }
            // The pulled buffer wraps brotli's internal buffer so we need to copy its content.
            ByteBuf output = Unpooled.wrappedBuffer(nativeBuffer);
            try {
                while (output.isReadable()) {
                    int length = Math.min(output.readableBytes(), MAX_FORWARDED_CHUNK_SIZE);
                    ByteBuf copy = ctx.alloc().buffer(length);
                    copy.writeBytes(output, length);
                    ctx.fireChannelRead(copy);
                    if (destroyed) {
                        // The internal buffer of the decoder is not valid anymore.
                        return false;
                    }
                }
                return true;
            } finally {
                output.release();
            }
        }

        private void push(int length) {
            pulledSinceLastPush = false;
            decoder.push(length);
        }

        private static int readBytes(ByteBuf in, ByteBuffer dest) {
            int limit = Math.min(in.readableBytes(), dest.remaining());
            ByteBuffer slice = dest.slice();
            slice.limit(limit);
            in.readBytes(slice);
            dest.position(dest.position() + limit);
            return limit;
        }

        private void destroy() {
            if (!destroyed) {
                destroyed = true;
                decoder.destroy();
            }
        }

        @Override
        protected void handlerRemoved0(ChannelHandlerContext ctx) throws Exception {
            try {
                destroy();
            } finally {
                super.handlerRemoved0(ctx);
            }
        }

        @Override
        public void channelInactive(ChannelHandlerContext ctx) throws Exception {
            try {
                destroy();
            } finally {
                super.channelInactive(ctx);
            }
        }
    }
}

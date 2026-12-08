/*
 * Copyright 2026 The Netty Project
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

import io.netty.buffer.AbstractByteBufAllocator;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.buffer.UnpooledByteBufAllocator;
import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.compression.Brotli;
import io.netty.handler.codec.compression.BrotliEncoder;
import io.netty.handler.codec.compression.DecompressionException;
import io.netty.handler.codec.compression.SnappyFrameDecoder;
import io.netty.handler.codec.compression.SnappyFrameEncoder;
import io.netty.handler.codec.compression.ZlibCodecFactory;
import io.netty.handler.codec.compression.ZlibWrapper;
import io.netty.util.AsciiString;
import io.netty.util.ByteProcessor;
import io.netty.util.CharsetUtil;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.invocation.InvocationOnMock;
import org.mockito.stubbing.Answer;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static io.netty.handler.codec.http.HttpHeaderNames.CONTENT_ENCODING;
import static io.netty.handler.codec.http.HttpHeaderValues.BR;
import static io.netty.handler.codec.http.HttpHeaderValues.DEFLATE;
import static io.netty.handler.codec.http.HttpHeaderValues.GZIP;
import static io.netty.handler.codec.http.HttpHeaderValues.X_DEFLATE;
import static io.netty.handler.codec.http.HttpHeaderValues.X_GZIP;
import static io.netty.handler.codec.http2.Http2CodecUtil.DEFAULT_MAX_FRAME_SIZE;
import static io.netty.handler.codec.http2.Http2Error.FLOW_CONTROL_ERROR;
import static io.netty.handler.codec.http2.Http2Exception.streamError;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.anyBoolean;
import static org.mockito.Mockito.anyInt;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class DelegatingDecompressorFrameListenerTest {
    private static final int STREAM_ID = 3;
    // Not supported by DelegatingDecompressorFrameListener out of the box, see newContentDecompressor(...) below.
    private static final AsciiString SNAPPY = AsciiString.cached("snappy");
    // SnappyFrameEncoder compresses its input in slices of Short.MAX_VALUE bytes, each one becoming a separate
    // chunk that SnappyFrameDecoder emits as its own decompressed buffer.
    private static final int CHUNK_SIZE = Short.MAX_VALUE;
    private static final int CHUNKS = 8;
    // 8 MiB of zeros compress to a few KiB with each of the supported content encodings.
    private static final int BOMB_SIZE = 8 * 1024 * 1024;
    // The maximum size of a single decompressed buffer that may be handed to the listener.
    private static final int MAX_DELIVERED_CHUNK_SIZE = 256 * 1024;
    private static final String FIRST_CHUNK = "first chunk of the content";
    private static final String SECOND_CHUNK = "second chunk of the content";

    private TrackingAllocator allocator;
    private EmbeddedChannel channel;
    private ChannelHandlerContext ctx;
    private Http2Connection connection;
    private Http2LocalFlowController flowController;
    private Http2FrameListener listener;
    private DelegatingDecompressorFrameListener decompressorListener;

    @BeforeEach
    public void setUp() throws Http2Exception {
        allocator = new TrackingAllocator();
        channel = new EmbeddedChannel();
        // The decompressor EmbeddedChannel shares the config (and so the allocator) of the parent channel.
        channel.config().setAllocator(allocator);
        ctx = mock(ChannelHandlerContext.class);
        when(ctx.channel()).thenReturn(channel);

        connection = new DefaultHttp2Connection(true);
        flowController = mock(Http2LocalFlowController.class);
        connection.local().flowController(flowController);
        connection.remote().createStream(STREAM_ID, false);

        listener = mock(Http2FrameListener.class);
        decompressorListener = new DelegatingDecompressorFrameListener(connection, listener) {
            @Override
            protected EmbeddedChannel newContentDecompressor(ChannelHandlerContext context,
                                                             CharSequence contentEncoding) throws Http2Exception {
                if (SNAPPY.contentEqualsIgnoreCase(contentEncoding)) {
                    return new EmbeddedChannel(context.channel().id(), context.channel().metadata().hasDisconnect(),
                            context.channel().config(), new SnappyFrameDecoder());
                }
                return super.newContentDecompressor(context, contentEncoding);
            }
        };
    }

    @AfterEach
    public void tearDown() {
        Http2Stream stream = connection.stream(STREAM_ID);
        if (stream != null) {
            stream.close();
        }
        channel.finishAndReleaseAll();
    }

    @Test
    public void testDecompressedBuffersReleasedOnSuccess() throws Exception {
        readHeaders(SNAPPY);
        ByteBuf data = snappyFramed("abc", "def");
        try {
            assertEquals(0, decompressorListener.onDataRead(ctx, STREAM_ID, data, 0, true));
            // Every decompressed chunk is delivered on its own, the end of the stream is signalled afterwards.
            verify(listener, times(2)).onDataRead(eq(ctx), eq(STREAM_ID), any(ByteBuf.class), eq(0), eq(false));
            verify(listener).onDataRead(eq(ctx), eq(STREAM_ID), any(ByteBuf.class), eq(0), eq(true));
            assertEquals(1, data.refCnt());
        } finally {
            data.release();
        }
    }

    @Test
    public void testDecompressedBuffersReleasedWhenListenerThrows() throws Exception {
        when(listener.onDataRead(any(ChannelHandlerContext.class), anyInt(), any(ByteBuf.class), anyInt(),
                anyBoolean())).thenThrow(new IllegalStateException("listener failure"));
        assertDecompressedBuffersReleasedOnFailure();
    }

    @Test
    public void testDecompressedBuffersReleasedWhenFlowControllerThrows() throws Exception {
        when(flowController.consumeBytes(any(Http2Stream.class), anyInt()))
                .thenThrow(streamError(STREAM_ID, FLOW_CONTROL_ERROR, "flow control failure"));
        assertDecompressedBuffersReleasedOnFailure();
    }

    private void assertDecompressedBuffersReleasedOnFailure() throws Http2Exception {
        readHeaders(SNAPPY);
        // A single DATA frame carrying two snappy chunks is decompressed into two buffers, so the second
        // (look-ahead) buffer is already held when the first one is passed to the listener.
        final ByteBuf data = snappyFramed("abc", "def");
        try {
            assertThrows(Http2Exception.class, new Executable() {
                @Override
                public void execute() throws Throwable {
                    decompressorListener.onDataRead(ctx, STREAM_ID, data, 0, false);
                }
            });
            // Uncompressed snappy chunks are retained slices of the input, so every decompressed buffer that was
            // not released keeps an extra reference on it.
            assertEquals(1, data.refCnt());
        } finally {
            data.release();
        }
    }

    @Test
    public void decompressedBufferIsReleasedWhenListenerThrows() throws Exception {
        readHeaders(SNAPPY);
        final Http2Exception failure = streamError(STREAM_ID, Http2Error.INTERNAL_ERROR, "boom");
        when(listener.onDataRead(any(ChannelHandlerContext.class), anyInt(), any(ByteBuf.class), anyInt(),
                anyBoolean())).thenAnswer(new Answer<Integer>() {
            @Override
            public Integer answer(InvocationOnMock invocation) throws Throwable {
                ByteBuf data = (ByteBuf) invocation.getArguments()[2];
                if (data.isReadable()) {
                    throw failure;
                }
                return (Integer) invocation.getArguments()[3];
            }
        });

        final ByteBuf compressed = compress(SNAPPY, new byte[CHUNKS * CHUNK_SIZE]);
        try {
            Http2Exception thrown = assertThrows(Http2Exception.class, new Executable() {
                @Override
                public void execute() throws Throwable {
                    decompressorListener.onDataRead(ctx, STREAM_ID, compressed, 0, false);
                }
            });
            assertSame(failure, thrown);
        } finally {
            compressed.release();
        }
        assertFalse(allocator.allocated.isEmpty());
        // The compressed input is written in slices, so the decoder may still hold the cumulated compressed bytes of
        // the next chunk. Those are released when the stream is closed and its decompressor cleaned up.
        connection.stream(STREAM_ID).close();
        // Neither the chunk handed to the failing listener nor any chunk decompressed afterwards may be retained.
        assertEquals(0, allocator.liveBuffers());
    }

    /**
     * Regression test for CVE-2026-56819. {@code DATA} frames which are received for a stream whose decompressor
     * was already closed must not leak. Before the fix the decompressor {@link EmbeddedChannel} threw because it was
     * not open anymore, but the in buffer was retained and the channel will not release it in that case, so a remote
     * peer was able to leak one reference of the received buffer per frame and so exhaust the memory of the JVM.
     */
    @Test
    public void dataFramesAfterDecompressorClosedDoNotLeak() throws Exception {
        readHeaders(SNAPPY);
        // Closes (finishes) the decompressor while it is still attached to the stream.
        ByteBuf endOfStreamData = Unpooled.buffer();
        try {
            decompressorListener.onDataRead(ctx, STREAM_ID, endOfStreamData, 0, true);
        } finally {
            if (endOfStreamData.refCnt() > 0) {
                endOfStreamData.release();
            }
        }

        // Replay the same buffer as if it were received via a flood of DATA frames for the already finished
        // stream. Each of them must fail the stream without taking ownership of the buffer, so its reference
        // count must not grow. Without the fix it climbs by one for every frame.
        final ByteBuf data = Unpooled.buffer().writeZero(16);
        try {
            for (int i = 0; i < 8; i++) {
                Http2Exception e = assertThrows(Http2Exception.class, new Executable() {
                    @Override
                    public void execute() throws Throwable {
                        decompressorListener.onDataRead(ctx, STREAM_ID, data, 0, false);
                    }
                });
                assertEquals(Http2Error.INTERNAL_ERROR, e.error());
                assertEquals(1, data.refCnt(), "buffer was retained by DATA frame " + i + " and never released");
            }
        } finally {
            data.release();
        }
    }

    /**
     * Regression test for CVE-2025-58057. A small, highly compressed DATA frame must not be fully inflated and
     * buffered before it is handed to the listener: each decompressed chunk has to be delivered (and released)
     * before the next one is produced.
     */
    @ParameterizedTest
    @ValueSource(ints = { 0, 10 })
    public void decompressedDataIsStreamedToListenerInsteadOfBuffered(final int padding) throws Exception {
        readHeaders(SNAPPY);
        final List<Integer> liveBuffersAtDelivery = new ArrayList<Integer>();
        final ByteBuf received = Unpooled.buffer();
        final boolean[] endOfStreamSeen = new boolean[1];
        when(listener.onDataRead(any(ChannelHandlerContext.class), anyInt(), any(ByteBuf.class), anyInt(),
                anyBoolean())).thenAnswer(new Answer<Integer>() {
            @Override
            public Integer answer(InvocationOnMock invocation) {
                ByteBuf data = (ByteBuf) invocation.getArguments()[2];
                int processed = data.readableBytes() + (Integer) invocation.getArguments()[3];
                if (data.isReadable()) {
                    liveBuffersAtDelivery.add(allocator.liveBuffers());
                    received.writeBytes(data);
                }
                if ((Boolean) invocation.getArguments()[4]) {
                    endOfStreamSeen[0] = true;
                }
                return processed;
            }
        });
        try {
            ByteBuf compressed = compress(SNAPPY, new byte[CHUNKS * CHUNK_SIZE]);
            final int compressedBytes = compressed.readableBytes();
            assertTrue(compressedBytes < CHUNK_SIZE, "payload must be highly compressed: " + compressedBytes);

            int returned;
            try {
                returned = decompressorListener.onDataRead(ctx, STREAM_ID, compressed, padding, true);
            } finally {
                compressed.release();
            }

            assertEquals(CHUNKS, liveBuffersAtDelivery.size());
            for (int live : liveBuffersAtDelivery) {
                // Only the chunk currently handed to the listener and the decoder's cumulation buffer (which holds the
                // compressed bytes of the next chunk) may be alive. Before the fix every chunk of the frame was
                // decompressed into the EmbeddedChannel's inbound queue before the first one was delivered.
                assertTrue(live <= 2, "decompressed buffers alive at delivery: " + liveBuffersAtDelivery);
            }
            assertEquals(0, allocator.liveBuffers());
            assertEquals(CHUNKS * CHUNK_SIZE, received.readableBytes());
            assertTrue(endOfStreamSeen[0]);
            assertConsumedBytes(compressedBytes + padding, returned);
        } finally {
            received.release();
        }
    }

    /**
     * Regression test for CVE-2025-58057. With the default decompressors a single small {@code DATA} frame which
     * inflates to many megabytes must be handed to the listener in multiple chunks of bounded size, instead of being
     * decompressed into memory all at once.
     */
    @ParameterizedTest
    @ValueSource(strings = { "gzip", "x-gzip", "deflate", "x-deflate", "br" })
    public void highlyCompressedDataIsDeliveredInBoundedChunks(final String contentEncoding) throws Exception {
        if (BR.contentEqualsIgnoreCase(contentEncoding)) {
            assumeTrue(Brotli.isAvailable(), "brotli is not available");
        }
        readHeaders(contentEncoding);
        final List<Integer> chunkSizes = new ArrayList<Integer>();
        final List<Integer> liveBuffersAtDelivery = new ArrayList<Integer>();
        final boolean[] nonZeroSeen = new boolean[1];
        final boolean[] endOfStreamSeen = new boolean[1];
        when(listener.onDataRead(any(ChannelHandlerContext.class), anyInt(), any(ByteBuf.class), anyInt(),
                anyBoolean())).thenAnswer(new Answer<Integer>() {
            @Override
            public Integer answer(InvocationOnMock invocation) {
                ByteBuf data = (ByteBuf) invocation.getArguments()[2];
                int processed = data.readableBytes() + (Integer) invocation.getArguments()[3];
                if (data.isReadable()) {
                    chunkSizes.add(data.readableBytes());
                    liveBuffersAtDelivery.add(allocator.liveBuffers());
                    if (data.forEachByte(ByteProcessor.FIND_NON_NUL) != -1) {
                        nonZeroSeen[0] = true;
                    }
                }
                if ((Boolean) invocation.getArguments()[4]) {
                    endOfStreamSeen[0] = true;
                }
                return processed;
            }
        });

        ByteBuf compressed = compress(contentEncoding, new byte[BOMB_SIZE]);
        final int compressedBytes = compressed.readableBytes();
        assertTrue(compressedBytes <= DEFAULT_MAX_FRAME_SIZE,
                "payload must fit into a single DATA frame: " + compressedBytes);

        int returned;
        try {
            returned = decompressorListener.onDataRead(ctx, STREAM_ID, compressed, 0, true);
        } finally {
            compressed.release();
        }

        assertTrue(chunkSizes.size() > 1, "decompressed data must be delivered in multiple chunks: " + chunkSizes);
        int total = 0;
        for (int size : chunkSizes) {
            assertTrue(size <= MAX_DELIVERED_CHUNK_SIZE, "decompressed chunk too large: " + chunkSizes);
            total += size;
        }
        assertEquals(BOMB_SIZE, total);
        assertFalse(nonZeroSeen[0], "decompressed content does not match");
        assertTrue(endOfStreamSeen[0]);
        for (int live : liveBuffersAtDelivery) {
            // Decompressed chunks must not pile up before they are handed to the listener.
            assertTrue(live <= 2, "decompressed buffers alive at delivery: " + liveBuffersAtDelivery);
        }
        assertEquals(0, allocator.liveBuffers());
        assertConsumedBytes(compressedBytes, returned);
    }

    /**
     * Regression test for CVE-2026-42587. A stream which decompresses into more bytes then {@code maxAllocation}
     * must be failed instead of having the decompressed data delivered to the listener.
     */
    @ParameterizedTest
    @ValueSource(strings = { "gzip", "deflate" })
    public void testDecompressionAbortedWhenMaxAllocationIsExceeded(String contentEncoding) throws Exception {
        final List<String> dispatched = new ArrayList<String>();
        final AtomicInteger errors = new AtomicInteger();
        final DelegatingDecompressorFrameListener listener =
                newLimitedListener(recordingListener(dispatched), 16, errors);
        initStream(listener, contentEncoding);

        final ByteBuf compressed = compress(contentEncoding,
                (FIRST_CHUNK + SECOND_CHUNK).getBytes(CharsetUtil.US_ASCII));
        try {
            Http2Exception e = assertThrows(Http2Exception.class, new Executable() {
                @Override
                public void execute() throws Throwable {
                    listener.onDataRead(ctx, STREAM_ID, compressed, 0, false);
                }
            });
            DecompressionException cause = findDecompressionException(e);
            assertNotNull(cause, "stream should have been failed with a DecompressionException but was: " + e);
            assertTrue(cause.getMessage().contains("maximum size"),
                    "unexpected DecompressionException message: " + cause.getMessage());
        } finally {
            releaseIfNeeded(compressed);
        }

        assertTrue(dispatched.isEmpty(), "no decompressed data must be dispatched, but got: " + dispatched);
        // Once the limit was hit the remaining output must be discarded silently instead of raising (and logging)
        // the error again for every chunk that is left, otherwise a peer could use a single bomb to flood the logs.
        assertEquals(1, errors.get());
        // Closing the stream releases everything the decompressor still holds.
        connection.stream(STREAM_ID).close();
        assertEquals(0, allocator.liveBuffers());
    }

    /**
     * Regression test for CVE-2026-42587. Each gzip member decompresses into less than {@code maxAllocation}, only
     * their sum exceeds it: the stream must be failed exactly once and no byte beyond the limit may be dispatched,
     * even though the decoder keeps emitting the output of the remaining members.
     */
    @Test
    public void testDecompressionAbortedOnceWhenMaxAllocationIsExceededAcrossOutputs() throws Exception {
        final List<String> dispatched = new ArrayList<String>();
        final AtomicInteger errors = new AtomicInteger();
        final DelegatingDecompressorFrameListener listener =
                newLimitedListener(recordingListener(dispatched), 16, errors);
        initStream(listener, GZIP);

        final String member = "0123456789";
        final ByteBuf compressed = Unpooled.buffer();
        for (int i = 0; i < 3; i++) {
            ByteBuf part = compress(GZIP, member.getBytes(CharsetUtil.US_ASCII));
            compressed.writeBytes(part);
            part.release();
        }
        try {
            Http2Exception e = assertThrows(Http2Exception.class, new Executable() {
                @Override
                public void execute() throws Throwable {
                    listener.onDataRead(ctx, STREAM_ID, compressed, 0, false);
                }
            });
            DecompressionException cause = findDecompressionException(e);
            assertNotNull(cause, "stream should have been failed with a DecompressionException but was: " + e);
            assertTrue(cause.getMessage().contains("maximum size"),
                    "unexpected DecompressionException message: " + cause.getMessage());
        } finally {
            releaseIfNeeded(compressed);
        }

        assertEquals(1, dispatched.size(), "only the output below the limit may be dispatched: " + dispatched);
        assertEquals(member, dispatched.get(0));
        assertEquals(1, errors.get());
        connection.stream(STREAM_ID).close();
        assertEquals(0, allocator.liveBuffers());
    }

    @ParameterizedTest
    @ValueSource(strings = { "gzip", "deflate" })
    public void testDecompressionNotAbortedBelowMaxAllocation(String contentEncoding) throws Exception {
        final List<String> dispatched = new ArrayList<String>();
        final AtomicInteger errors = new AtomicInteger();
        DelegatingDecompressorFrameListener listener =
                newLimitedListener(recordingListener(dispatched), 1024, errors);
        initStream(listener, contentEncoding);

        ByteBuf compressed = compress(contentEncoding, (FIRST_CHUNK + SECOND_CHUNK).getBytes(CharsetUtil.US_ASCII));
        try {
            listener.onDataRead(ctx, STREAM_ID, compressed, 0, false);
        } finally {
            releaseIfNeeded(compressed);
        }

        assertEquals(0, errors.get());
        StringBuilder content = new StringBuilder();
        for (String chunk : dispatched) {
            content.append(chunk);
        }
        assertEquals(FIRST_CHUNK + SECOND_CHUNK, content.toString());
        assertEquals(0, allocator.liveBuffers());
    }

    @Test
    public void testNegativeMaxAllocationRejected() {
        assertThrows(IllegalArgumentException.class, new Executable() {
            @Override
            public void execute() {
                new DelegatingDecompressorFrameListener(connection, new Http2FrameAdapter(), -1);
            }
        });
        assertThrows(IllegalArgumentException.class, new Executable() {
            @Override
            public void execute() {
                new DelegatingDecompressorFrameListener(connection, new Http2FrameAdapter(), false, -1);
            }
        });
    }

    private void readHeaders(CharSequence contentEncoding) throws Http2Exception {
        decompressorListener.onHeadersRead(ctx, STREAM_ID,
                new DefaultHttp2Headers().set(CONTENT_ENCODING, contentEncoding), 0, false);
    }

    private void initStream(DelegatingDecompressorFrameListener listener, CharSequence contentEncoding)
            throws Http2Exception {
        listener.onHeadersRead(ctx, STREAM_ID,
                new DefaultHttp2Headers().set(CONTENT_ENCODING, contentEncoding), 0, false);
    }

    /**
     * All compressed bytes (including padding) must be returned to the flow controller exactly once.
     */
    private void assertConsumedBytes(int expected, int returned) throws Http2Exception {
        ArgumentCaptor<Integer> consumed = ArgumentCaptor.forClass(Integer.class);
        verify(flowController, atLeastOnce()).consumeBytes(eq(connection.stream(STREAM_ID)), consumed.capture());
        int totalConsumed = returned;
        for (int bytes : consumed.getAllValues()) {
            totalConsumed += bytes;
        }
        assertEquals(expected, totalConsumed);
    }

    private static ByteBuf compress(CharSequence contentEncoding, byte[] data) {
        final ChannelHandler encoder;
        if (GZIP.contentEqualsIgnoreCase(contentEncoding) || X_GZIP.contentEqualsIgnoreCase(contentEncoding)) {
            encoder = ZlibCodecFactory.newZlibEncoder(ZlibWrapper.GZIP, 9);
        } else if (DEFLATE.contentEqualsIgnoreCase(contentEncoding) ||
                X_DEFLATE.contentEqualsIgnoreCase(contentEncoding)) {
            encoder = ZlibCodecFactory.newZlibEncoder(ZlibWrapper.ZLIB, 9);
        } else if (BR.contentEqualsIgnoreCase(contentEncoding)) {
            encoder = new BrotliEncoder();
        } else if (SNAPPY.contentEqualsIgnoreCase(contentEncoding)) {
            encoder = new SnappyFrameEncoder();
        } else {
            throw new IllegalArgumentException("unsupported content encoding: " + contentEncoding);
        }
        EmbeddedChannel channel = new EmbeddedChannel(encoder);
        try {
            assertTrue(channel.writeOutbound(Unpooled.wrappedBuffer(data)));
            // Closing the channel writes the trailer of the compressed stream (if any).
            channel.finish();
            ByteBuf compressed = Unpooled.buffer();
            for (;;) {
                ByteBuf buf = channel.readOutbound();
                if (buf == null) {
                    break;
                }
                compressed.writeBytes(buf);
                buf.release();
            }
            return compressed;
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    private static ByteBuf snappyFramed(String... chunks) {
        ByteBuf framed = Unpooled.buffer();
        // Stream identifier chunk.
        framed.writeByte(0xff).writeMediumLE(6).writeBytes("sNaPpY".getBytes(CharsetUtil.US_ASCII));
        for (String chunk : chunks) {
            byte[] bytes = chunk.getBytes(CharsetUtil.US_ASCII);
            // Uncompressed data chunk: type, length (checksum + data), checksum (not validated) and data.
            framed.writeByte(0x01).writeMediumLE(4 + bytes.length).writeIntLE(0).writeBytes(bytes);
        }
        return framed;
    }

    private static Http2FrameListener recordingListener(final List<String> dispatched) {
        return new Http2FrameAdapter() {
            @Override
            public int onDataRead(ChannelHandlerContext ctx, int streamId, ByteBuf data, int padding,
                    boolean endOfStream) throws Http2Exception {
                dispatched.add(data.toString(CharsetUtil.US_ASCII));
                return data.readableBytes() + padding;
            }
        };
    }

    /**
     * Creates a listener that enforces {@code maxAllocation}. Every exception that is propagated through the
     * decompressor pipeline is counted.
     */
    private DelegatingDecompressorFrameListener newLimitedListener(Http2FrameListener delegate, int maxAllocation,
                                                                   final AtomicInteger errors) {
        return new DelegatingDecompressorFrameListener(connection, delegate, true, maxAllocation) {
            @Override
            protected EmbeddedChannel newContentDecompressor(ChannelHandlerContext ctx, CharSequence contentEncoding)
                    throws Http2Exception {
                EmbeddedChannel decompressor = super.newContentDecompressor(ctx, contentEncoding);
                if (decompressor != null) {
                    decompressor.pipeline().addLast(new ChannelInboundHandlerAdapter() {
                        @Override
                        public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) throws Exception {
                            errors.incrementAndGet();
                            ctx.fireExceptionCaught(cause);
                        }
                    });
                }
                return decompressor;
            }
        };
    }

    private static DecompressionException findDecompressionException(Throwable cause) {
        while (cause != null) {
            if (cause instanceof DecompressionException) {
                return (DecompressionException) cause;
            }
            Throwable next = cause.getCause();
            if (next == cause) {
                break;
            }
            cause = next;
        }
        return null;
    }

    private static void releaseIfNeeded(ByteBuf buf) {
        // Only drop the reference owned by the test. The decompressor may still hold its own reference to the
        // compressed data which it did not fully consume yet, that one is released once the stream is closed.
        if (buf.refCnt() > 0) {
            buf.release();
        }
    }

    private static final class TrackingAllocator extends AbstractByteBufAllocator {
        final List<ByteBuf> allocated = new ArrayList<ByteBuf>();

        TrackingAllocator() {
            super(false);
        }

        @Override
        protected ByteBuf newHeapBuffer(int initialCapacity, int maxCapacity) {
            ByteBuf buf = UnpooledByteBufAllocator.DEFAULT.heapBuffer(initialCapacity, maxCapacity);
            allocated.add(buf);
            return buf;
        }

        @Override
        protected ByteBuf newDirectBuffer(int initialCapacity, int maxCapacity) {
            ByteBuf buf = UnpooledByteBufAllocator.DEFAULT.directBuffer(initialCapacity, maxCapacity);
            allocated.add(buf);
            return buf;
        }

        @Override
        public boolean isDirectBufferPooled() {
            return false;
        }

        int liveBuffers() {
            int live = 0;
            for (ByteBuf buf : allocated) {
                if (buf.refCnt() > 0) {
                    live++;
                }
            }
            return live;
        }
    }
}

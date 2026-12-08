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
import io.netty.buffer.UnpooledDirectByteBuf;
import io.netty.buffer.UnpooledHeapByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.compression.Brotli;
import io.netty.handler.codec.compression.BrotliEncoder;
import io.netty.handler.codec.compression.DecompressionException;
import io.netty.util.AsciiString;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayOutputStream;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.util.Random;
import java.util.zip.DeflaterOutputStream;
import java.util.zip.GZIPOutputStream;

import static io.netty.handler.codec.http.HttpHeaderNames.CONTENT_ENCODING;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.mockito.Mockito.mock;

/**
 * Regression tests for CVE-2026-42587: a small, highly compressed {@code DATA} frame must never make
 * {@link DelegatingDecompressorFrameListener} allocate (much) more than the configured {@code maxAllocation}, no
 * matter which {@code content-encoding} is used. Every buffer the decompressor allocates goes through a
 * {@link CountingAllocator}, which records the peak amount of memory that was held at once while the frame was
 * processed, so these tests fail if the whole decompressed output is materialized before the limit is enforced.
 */
public class DelegatingDecompressorFrameListenerBombTest {

    private static final int STREAM_ID = 3;
    private static final int MAX_ALLOCATION = 64 * 1024;
    // Zero filled data compresses to (at most) a few hundred KiB but expands to BOMB_SIZE once decompressed.
    private static final int BOMB_SIZE = 16 * 1024 * 1024;
    // At most maxAllocation bytes of output plus one bounded working buffer may be held at any time.
    private static final long MAX_HELD_BYTES = 2L * MAX_ALLOCATION + 4096;
    private static final int FRAME_SIZE = 16 * 1024;

    private EmbeddedChannel parent;
    private ChannelHandlerContext ctx;
    private Http2Connection connection;
    private CountingAllocator allocator;
    private ByteArrayOutputStream delivered;

    @BeforeEach
    public void setUp() throws Http2Exception {
        allocator = new CountingAllocator();
        parent = new EmbeddedChannel(new ChannelInboundHandlerAdapter());
        // The decompressor shares the config, and so the allocator, of the parent channel.
        parent.config().setAllocator(allocator);
        ctx = parent.pipeline().firstContext();
        connection = new DefaultHttp2Connection(true);
        connection.local().flowController(mock(Http2LocalFlowController.class));
        connection.remote().createStream(STREAM_ID, false);
        delivered = new ByteArrayOutputStream();
    }

    @AfterEach
    public void tearDown() {
        Http2Stream stream = connection.stream(STREAM_ID);
        if (stream != null) {
            // Closing the stream releases everything the decompressor still holds.
            stream.close();
        }
        parent.finishAndReleaseAll();
    }

    @ParameterizedTest
    @ValueSource(strings = { "gzip", "deflate", "br" })
    public void testSingleFrameBombRejectedBeforeFullAllocation(String encoding) throws Exception {
        assumeEncodingAvailable(encoding);
        final DelegatingDecompressorFrameListener listener = newListener(MAX_ALLOCATION);
        initStream(listener, encoding);

        final ByteBuf bomb = Unpooled.wrappedBuffer(compress(encoding, new byte[BOMB_SIZE]));
        try {
            assertTrue(bomb.readableBytes() * 16L < BOMB_SIZE,
                    encoding + ": payload of " + bomb.readableBytes() + " bytes is not a decompression bomb");
            allocator.resetPeak();
            Http2Exception e = assertThrows(Http2Exception.class, new Executable() {
                @Override
                public void execute() throws Throwable {
                    listener.onDataRead(ctx, STREAM_ID, bomb, 0, false);
                }
            });
            assertMaximumSizeExceeded(encoding, e);
        } finally {
            releaseIfNeeded(bomb);
        }

        assertTrue(allocator.peak() <= MAX_HELD_BYTES, encoding + ": " + allocator.peak() +
                " bytes were held at once while decompressing, maxAllocation is " + MAX_ALLOCATION);
        assertTrue(delivered.size() <= MAX_ALLOCATION, encoding + ": " + delivered.size() +
                " decompressed bytes were delivered, maxAllocation is " + MAX_ALLOCATION);
    }

    @ParameterizedTest
    @ValueSource(strings = { "gzip", "deflate", "br" })
    public void testLimitEnforcedAcrossDataFrames(String encoding) throws Exception {
        assumeEncodingAvailable(encoding);
        DelegatingDecompressorFrameListener listener = newListener(MAX_ALLOCATION);
        initStream(listener, encoding);

        // Incompressible data so the compressed stream is spread over many DATA frames which each only decompress
        // into a fraction of maxAllocation. Only the sum of all of them exceeds the limit.
        ByteBuf compressed = Unpooled.wrappedBuffer(compress(encoding, randomBytes(4 * MAX_ALLOCATION)));
        Http2Exception failure = null;
        try {
            while (compressed.isReadable() && failure == null) {
                // Copy every frame so it has its own reference count, like a DATA frame read from the wire.
                ByteBuf frame = compressed.readBytes(Math.min(FRAME_SIZE, compressed.readableBytes()));
                try {
                    listener.onDataRead(ctx, STREAM_ID, frame, 0, !compressed.isReadable());
                } catch (Http2Exception e) {
                    failure = e;
                } finally {
                    releaseIfNeeded(frame);
                }
            }
        } finally {
            releaseIfNeeded(compressed);
        }

        assertNotNull(failure, encoding + ": stream exceeding maxAllocation was not failed");
        assertMaximumSizeExceeded(encoding, failure);
        assertTrue(delivered.size() <= MAX_ALLOCATION, encoding + ": " + delivered.size() +
                " decompressed bytes were delivered, maxAllocation is " + MAX_ALLOCATION);
    }

    @ParameterizedTest
    @ValueSource(strings = { "gzip", "deflate", "br" })
    public void testContentBelowLimitDecompressedIntact(String encoding) throws Exception {
        assumeEncodingAvailable(encoding);
        DelegatingDecompressorFrameListener listener = newListener(MAX_ALLOCATION);
        initStream(listener, encoding);

        byte[] content = compressibleBytes(MAX_ALLOCATION / 2);
        ByteBuf compressed = Unpooled.wrappedBuffer(compress(encoding, content));
        try {
            listener.onDataRead(ctx, STREAM_ID, compressed, 0, true);
        } finally {
            releaseIfNeeded(compressed);
        }

        assertArrayEquals(content, delivered.toByteArray(), encoding + ": decompressed content differs");
    }

    private static void assumeEncodingAvailable(String encoding) {
        if ("br".equals(encoding)) {
            assumeTrue(Brotli.isAvailable(), "brotli4j is not available");
        }
    }

    private static void assertMaximumSizeExceeded(String encoding, Throwable failure) {
        Throwable cause = failure;
        while (cause != null && !(cause instanceof DecompressionException)) {
            Throwable next = cause.getCause();
            cause = next == cause ? null : next;
        }
        assertNotNull(cause, encoding + ": stream should have been failed with a DecompressionException but was: "
                + failure);
        assertTrue(String.valueOf(cause.getMessage()).contains("maximum size"),
                encoding + ": unexpected DecompressionException message: " + cause.getMessage());
    }

    private void initStream(DelegatingDecompressorFrameListener listener, String encoding) throws Http2Exception {
        Http2Headers headers = new DefaultHttp2Headers();
        headers.set(CONTENT_ENCODING, new AsciiString(encoding));
        listener.onHeadersRead(ctx, STREAM_ID, headers, 0, false);
    }

    private DelegatingDecompressorFrameListener newListener(int maxAllocation) {
        return new DelegatingDecompressorFrameListener(connection, new Http2FrameAdapter() {
            @Override
            public int onDataRead(ChannelHandlerContext ctx, int streamId, ByteBuf data, int padding,
                    boolean endOfStream) throws Http2Exception {
                byte[] bytes = new byte[data.readableBytes()];
                data.getBytes(data.readerIndex(), bytes);
                delivered.write(bytes, 0, bytes.length);
                return bytes.length + padding;
            }
        }, true, maxAllocation);
    }

    private static byte[] compress(String encoding, byte[] data) throws Exception {
        if ("br".equals(encoding)) {
            return brotli(data);
        }
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        OutputStream os;
        if ("gzip".equals(encoding)) {
            os = new GZIPOutputStream(bytes);
        } else if ("deflate".equals(encoding)) {
            os = new DeflaterOutputStream(bytes);
        } else {
            throw new IllegalArgumentException("Unsupported encoding: " + encoding);
        }
        try {
            os.write(data);
        } finally {
            os.close();
        }
        return bytes.toByteArray();
    }

    private static byte[] brotli(byte[] data) {
        // The BrotliEncoder of this version encodes every message as a complete brotli stream of its own.
        EmbeddedChannel encoder = new EmbeddedChannel(new BrotliEncoder());
        ByteArrayOutputStream compressed = new ByteArrayOutputStream();
        try {
            encoder.writeOutbound(Unpooled.wrappedBuffer(data));
            for (;;) {
                ByteBuf part = encoder.readOutbound();
                if (part == null) {
                    break;
                }
                byte[] bytes = new byte[part.readableBytes()];
                part.readBytes(bytes);
                compressed.write(bytes, 0, bytes.length);
                part.release();
            }
        } finally {
            encoder.finishAndReleaseAll();
        }
        return compressed.toByteArray();
    }

    private static byte[] randomBytes(int length) {
        byte[] bytes = new byte[length];
        new Random(42).nextBytes(bytes);
        return bytes;
    }

    private static byte[] compressibleBytes(int length) {
        byte[] bytes = new byte[length];
        Random random = new Random(42);
        for (int i = 0; i < bytes.length; i++) {
            bytes[i] = i % 4 != 0 ? 0 : (byte) random.nextInt();
        }
        return bytes;
    }

    private static void releaseIfNeeded(ByteBuf buf) {
        // Only drop the reference owned by the test. The decompressor may still hold its own reference to a frame
        // which it did not fully consume yet, that one is released once the stream is closed.
        if (buf.refCnt() > 0) {
            buf.release();
        }
    }

    /**
     * Unpooled allocator which keeps track of the memory held by all buffers it handed out (including the memory
     * that is allocated when a buffer grows), and of the peak of it.
     */
    private static final class CountingAllocator extends AbstractByteBufAllocator {
        private long held;
        private long peak;

        CountingAllocator() {
            super(false);
        }

        void allocated(int bytes) {
            held += bytes;
            if (held > peak) {
                peak = held;
            }
        }

        void freed(int bytes) {
            held -= bytes;
        }

        void resetPeak() {
            peak = held;
        }

        long peak() {
            return peak;
        }

        @Override
        protected ByteBuf newHeapBuffer(int initialCapacity, int maxCapacity) {
            return new CountingHeapByteBuf(this, initialCapacity, maxCapacity);
        }

        @Override
        protected ByteBuf newDirectBuffer(int initialCapacity, int maxCapacity) {
            return new CountingDirectByteBuf(this, initialCapacity, maxCapacity);
        }

        @Override
        public boolean isDirectBufferPooled() {
            return false;
        }
    }

    private static final class CountingHeapByteBuf extends UnpooledHeapByteBuf {
        CountingHeapByteBuf(CountingAllocator alloc, int initialCapacity, int maxCapacity) {
            super(alloc, initialCapacity, maxCapacity);
        }

        @Override
        protected byte[] allocateArray(int initialCapacity) {
            ((CountingAllocator) alloc()).allocated(initialCapacity);
            return super.allocateArray(initialCapacity);
        }

        @Override
        protected void freeArray(byte[] array) {
            ((CountingAllocator) alloc()).freed(array.length);
            super.freeArray(array);
        }
    }

    private static final class CountingDirectByteBuf extends UnpooledDirectByteBuf {
        CountingDirectByteBuf(CountingAllocator alloc, int initialCapacity, int maxCapacity) {
            super(alloc, initialCapacity, maxCapacity);
        }

        @Override
        protected ByteBuffer allocateDirect(int initialCapacity) {
            ((CountingAllocator) alloc()).allocated(initialCapacity);
            return super.allocateDirect(initialCapacity);
        }

        @Override
        protected void freeDirect(ByteBuffer buffer) {
            ((CountingAllocator) alloc()).freed(buffer.capacity());
            super.freeDirect(buffer);
        }
    }
}

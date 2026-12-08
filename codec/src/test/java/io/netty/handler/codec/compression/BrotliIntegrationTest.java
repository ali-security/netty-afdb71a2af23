/*
 * Copyright 2014 The Netty Project
 *
 * The Netty Project licenses this file to you under the Apache License,
 * version 2.0 (the "License"); you may not use this file except in compliance
 * with the License. You may obtain a copy of the License at:
 *
 *   https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 * License for the specific language governing permissions and limitations
 * under the License.
 */
package io.netty.handler.codec.compression;

import com.aayushatharva.brotli4j.encoder.BrotliOutputStream;
import com.aayushatharva.brotli4j.encoder.Encoder;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelOutboundHandlerAdapter;
import io.netty.channel.ChannelPromise;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.util.internal.PlatformDependent;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.condition.DisabledIf;

import java.io.ByteArrayOutputStream;
import java.io.IOException;

@DisabledIf(value = "isNotSupported", disabledReason = "Brotli is not supported on this platform")
public class BrotliIntegrationTest extends AbstractIntegrationTest {

    @BeforeAll
    static void setUp() {
        try {
            Brotli.ensureAvailability();
        } catch (Throwable throwable) {
            throw new ExceptionInInitializerError(throwable);
        }
    }

    static boolean isNotSupported() {
        return PlatformDependent.isOsx() && "aarch_64".equals(PlatformDependent.normalizedArch());
    }

    @Override
    protected EmbeddedChannel createEncoder() {
        return new EmbeddedChannel(new BrotliStreamEncoder());
    }

    @Override
    protected EmbeddedChannel createDecoder() {
        return new EmbeddedChannel(new BrotliDecoder());
    }

    /**
     * The {@code BrotliEncoder} of this version finishes a complete Brotli stream per message, while
     * {@link BrotliDecoder} reads a single stream, so encode all written data as one Brotli stream via
     * brotli4j directly. The stream is finished when the channel is closed.
     */
    static final class BrotliStreamEncoder extends ChannelOutboundHandlerAdapter {
        private final ByteArrayOutputStream compressed = new ByteArrayOutputStream();
        private BrotliOutputStream brotli;
        private boolean finished;

        private BrotliOutputStream brotli() throws IOException {
            if (brotli == null) {
                brotli = new BrotliOutputStream(compressed, new Encoder.Parameters().setQuality(4));
            }
            return brotli;
        }

        private ByteBuf drain() {
            ByteBuf buf = Unpooled.wrappedBuffer(compressed.toByteArray());
            compressed.reset();
            return buf;
        }

        @Override
        public void write(ChannelHandlerContext ctx, Object msg, ChannelPromise promise) throws Exception {
            ByteBuf buf = (ByteBuf) msg;
            try {
                BrotliOutputStream stream = brotli();
                buf.readBytes(stream, buf.readableBytes());
                // Flush every message, as closing a BrotliOutputStream that still buffers data may
                // produce a truncated stream.
                stream.flush();
            } finally {
                buf.release();
            }
            ctx.write(drain(), promise);
        }

        @Override
        public void close(ChannelHandlerContext ctx, ChannelPromise promise) throws Exception {
            if (!finished) {
                finished = true;
                brotli().close();
                ctx.writeAndFlush(drain());
            }
            ctx.close(promise);
        }
    }
}

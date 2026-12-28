/*
 * Copyright 2026 Bloomberg Finance L.P.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.bloomberg.bmq.impl.infr.io;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ReadOnlyBufferException;
import org.junit.jupiter.api.Test;

class ByteBufferOutputStreamTest {

    private static byte[] bytes(int from, int count) {
        byte[] b = new byte[count];
        for (int i = 0; i < count; i++) {
            b[i] = (byte) (from + i);
        }
        return b;
    }

    private static byte[] concat(ByteBuffer[] buffers) {
        int size = 0;
        for (ByteBuffer b : buffers) {
            size += b.remaining();
        }
        ByteBuffer out = ByteBuffer.allocate(size);
        for (ByteBuffer b : buffers) {
            out.put(b.duplicate());
        }
        return out.array();
    }

    private static byte[] concat(byte[]... arrays) {
        int size = 0;
        for (byte[] a : arrays) {
            size += a.length;
        }
        ByteBuffer out = ByteBuffer.allocate(size);
        for (byte[] a : arrays) {
            out.put(a);
        }
        return out.array();
    }

    @Test
    void testWriteBytesCopiesAcrossBuffers() throws IOException {
        ByteBufferOutputStream bbos = new ByteBufferOutputStream(16);
        byte[] data = bytes(0, 100);
        ByteBuffer src = ByteBuffer.wrap(data);
        src.position(50); // writeBytes() copies from index 0

        bbos.writeBytes(src);

        assertEquals(100, bbos.size());
        assertEquals(src.limit(), src.position());
        assertArrayEquals(data, concat(bbos.peek()));

        // Changing the source does not change the stream
        data[0] = 42;
        assertEquals(0, concat(bbos.peek())[0]);
    }

    @Test
    void testWriteBufferDoesNotCopy() throws IOException {
        ByteBufferOutputStream bbos = new ByteBufferOutputStream();
        byte[] head = bytes(0, 4);
        byte[] data = bytes(10, 100);
        byte[] tail = bytes(50, 4);
        ByteBuffer src = ByteBuffer.wrap(data);
        src.position(20).limit(80);

        bbos.write(head);
        bbos.writeBuffer(src);
        bbos.write(tail);

        // Source is not modified
        assertEquals(20, src.position());
        assertEquals(80, src.limit());

        assertEquals(4 + 60 + 4, bbos.size());
        byte[] middle = new byte[60];
        System.arraycopy(data, 20, middle, 0, 60);
        assertArrayEquals(concat(head, middle, tail), concat(bbos.peek()));

        // Content is shared with the source
        data[20] = 99;
        assertEquals(99, concat(bbos.peek())[4]);
    }

    @Test
    void testWriteBufferReusesUnusedSpace() throws IOException {
        ByteBufferOutputStream bbos = new ByteBufferOutputStream(1024);
        bbos.writeInt(1);
        bbos.writeBuffer(ByteBuffer.wrap(bytes(0, 10)));
        bbos.writeInt(2);

        ByteBuffer[] bufs = bbos.peek();
        assertEquals(3, bufs.length);
        // The second int went into the unused tail of the first buffer
        assertEquals(4 + 10 + 4, bbos.size());
        assertEquals(2, bufs[2].getInt(0));
        assertEquals(1, bufs[0].getInt(0));
    }

    @Test
    void testWriteEmptyBuffer() throws IOException {
        ByteBufferOutputStream bbos = new ByteBufferOutputStream();
        bbos.writeBuffer(ByteBuffer.allocate(0));
        assertEquals(0, bbos.size());
        assertEquals(1, bbos.peek().length);
    }

    @Test
    void testPeekDoesNotChangeStream() throws IOException {
        ByteBufferOutputStream bbos = new ByteBufferOutputStream(8);
        bbos.write(bytes(0, 20));

        ByteBuffer[] first = bbos.peek();
        ByteBuffer[] second = bbos.peek();
        assertArrayEquals(concat(first), concat(second));
        assertEquals(20, bbos.size());

        // Stream can still be written to
        bbos.write(bytes(20, 5));
        assertArrayEquals(bytes(0, 25), concat(bbos.peek()));

        // Earlier views are unchanged and read-only
        assertArrayEquals(bytes(0, 20), concat(first));
        assertThrows(ReadOnlyBufferException.class, () -> first[0].put(0, (byte) 1));
    }

    @Test
    void testWriteBuffersFromStream() throws IOException {
        ByteBufferOutputStream src = new ByteBufferOutputStream(8);
        src.write(bytes(0, 20));
        int srcSize = src.size();

        ByteBufferOutputStream dst = new ByteBufferOutputStream();
        dst.writeInt(7);
        dst.writeBuffers(src);

        assertEquals(srcSize, src.size());
        assertEquals(4 + 20, dst.size());
        assertArrayEquals(concat(new byte[] {0, 0, 0, 7}, bytes(0, 20)), concat(dst.peek()));
    }

    @Test
    void testWriteBytesFromStreamDoesNotModifySource() throws IOException {
        ByteBufferOutputStream src = new ByteBufferOutputStream(8);
        src.write(bytes(0, 20));

        ByteBufferOutputStream dst = new ByteBufferOutputStream(8);
        dst.writeBytes(src);
        dst.writeBytes(src);

        assertEquals(20, src.size());
        assertArrayEquals(bytes(0, 20), concat(src.peek()));
        assertArrayEquals(concat(bytes(0, 20), bytes(0, 20)), concat(dst.peek()));
    }

    @Test
    void testResetReturnsAttachedBuffers() throws IOException {
        ByteBufferOutputStream bbos = new ByteBufferOutputStream();
        ByteBuffer src = ByteBuffer.wrap(bytes(0, 10));
        bbos.writeShort(5);
        bbos.writeBuffer(src);

        ByteBuffer[] bufs = bbos.reset();
        assertEquals(0, bbos.size());
        assertArrayEquals(concat(new byte[] {0, 5}, bytes(0, 10)), concat(bufs));
        assertThrows(IOException.class, () -> bbos.writeBuffer(src));
    }

    @Test
    void testAttachedBufferIsNotWritable() throws IOException {
        ByteBufferOutputStream bbos = new ByteBufferOutputStream();
        ByteBuffer src = ByteBuffer.wrap(bytes(0, 10));
        bbos.writeBuffer(src);
        bbos.write(bytes(10, 10));

        // Writes after an attached buffer never touch the source
        assertArrayEquals(bytes(0, 10), src.array());
        assertArrayEquals(bytes(0, 20), concat(bbos.peek()));
    }
}

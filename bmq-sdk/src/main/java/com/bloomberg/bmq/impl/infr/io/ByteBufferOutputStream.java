/*
 * Copyright 2022 Bloomberg Finance L.P.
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

import com.bloomberg.bmq.impl.infr.util.Argument;
import com.bloomberg.bmq.impl.infr.util.Limits;
import java.io.DataOutput;
import java.io.IOException;
import java.io.OutputStream;
import java.lang.invoke.MethodHandles;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class ByteBufferOutputStream extends OutputStream implements DataOutput {
    static final Logger logger = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());

    private ArrayList<ByteBuffer> bbArray;
    private ByteBuffer currentBuffer;

    private int currentBufferIndex = 0;
    private int bufSize;
    private int prevBuffersNumBytes;

    private boolean isOpen;

    private static final int KB = 1024;
    private static final int DEFAULT_BUF_SIZE = 4 * KB;

    // Minimum unused space of a buffer worth keeping when a buffer is attached
    private static final int MIN_TAIL_SIZE = 64;

    public ByteBufferOutputStream() {
        init(DEFAULT_BUF_SIZE);
    }

    public ByteBufferOutputStream(int bufSize) {
        init(Argument.expectPositive(bufSize, "bufSize"));
    }

    private void init(int bufSize) {
        bbArray = new ArrayList<>();
        this.bufSize = bufSize;
        currentBuffer = ByteBuffer.allocate(bufSize);
        bbArray.add(currentBuffer);
        currentBufferIndex = 0;
        isOpen = true;
        prevBuffersNumBytes = 0;
    }

    @Override
    public void write(int b) throws IOException {
        if (!isOpen) throw new IOException("Stream closed");

        if (currentBuffer.remaining() < Limits.BYTE_SIZE) getNewBuffer();

        currentBuffer.put((byte) b);
    }

    @Override
    public void write(byte[] ba) throws IOException {
        write(ba, 0, ba.length);
    }

    @Override
    public void write(byte[] ba, int offset, int length) throws IOException {
        if (!isOpen) throw new IOException("Stream closed");

        if (length <= 0 || (length > ba.length - offset)) return;

        int numBytesLeft = length;
        while (numBytesLeft > 0) {
            // The current buffer may be a full attached read-only segment
            if (!currentBuffer.hasRemaining()) getNewBuffer();

            int numToWrite = Math.min(numBytesLeft, currentBuffer.remaining());
            currentBuffer.put(ba, offset, numToWrite);
            numBytesLeft -= numToWrite;
            offset += numToWrite;
        }
    }

    public void writeBoolean(boolean v) throws IOException {
        throw new UnsupportedOperationException();
    }

    public void writeByte(int v) throws IOException {
        if (!isOpen) throw new IOException("Stream closed");

        if (currentBuffer.remaining() < Limits.BYTE_SIZE) getNewBuffer();

        currentBuffer.put((byte) v);
    }

    public void writeBytes(String s) throws IOException {
        throw new UnsupportedOperationException();
    }

    /**
     * Copies all bytes of the specified buffer, from index 0 to its limit, into this stream. The
     * buffer's position is moved to its limit.
     *
     * @param b buffer to copy bytes from
     * @throws IOException if the stream is not open
     */
    public void writeBytes(ByteBuffer b) throws IOException {
        if (!isOpen) throw new IOException("Stream closed");
        b.rewind();
        copyRemaining(b);
    }

    private void copyRemaining(ByteBuffer b) {
        while (b.hasRemaining()) {
            if (!currentBuffer.hasRemaining()) {
                getNewBuffer();
            }
            final int n = Math.min(b.remaining(), currentBuffer.remaining());
            currentBuffer.put(b.slice(b.position(), n));
            b.position(b.position() + n);
        }
    }

    /**
     * Appends the remaining bytes of the specified buffer, from its position to its limit, to this
     * stream without copying them. The buffer itself is not modified, but its content is shared
     * with this stream and must not be changed while the stream or any buffers obtained from it are
     * in use.
     *
     * @param b buffer to append
     * @throws IOException if the stream is not open
     */
    public void writeBuffer(ByteBuffer b) throws IOException {
        if (!isOpen) throw new IOException("Stream closed");
        if (!b.hasRemaining()) return;

        // Keep unused space of the current buffer for subsequent writes.
        ByteBuffer tail = null;
        if (!currentBuffer.isReadOnly() && currentBuffer.remaining() >= MIN_TAIL_SIZE) {
            tail = currentBuffer.slice();
            currentBuffer.limit(currentBuffer.position());
        }

        // Attached segments are stored as full, read-only buffers.
        ByteBuffer segment = b.slice().asReadOnlyBuffer();
        segment.position(segment.limit());

        prevBuffersNumBytes += currentBuffer.position();
        bbArray.add(++currentBufferIndex, segment);
        currentBuffer = segment;

        if (tail != null) {
            bbArray.add(currentBufferIndex + 1, tail);
        }
    }

    /**
     * Appends the remaining bytes of each specified buffer without copying them.
     *
     * @param buffers buffers to append
     * @throws IOException if the stream is not open
     * @see #writeBuffer(ByteBuffer)
     */
    public void writeBuffers(ByteBuffer... buffers) throws IOException {
        for (ByteBuffer b : buffers) {
            writeBuffer(b);
        }
    }

    /**
     * Appends the content of the specified stream to this stream without copying it. The specified
     * stream is not modified, but must not be reset while this stream is in use.
     *
     * @param bbos stream to append
     * @throws IOException if either stream is not open
     */
    public void writeBuffers(ByteBufferOutputStream bbos) throws IOException {
        if (!isOpen || !bbos.isOpen) throw new IOException("Stream closed");
        writeBuffers(bbos.peek());
    }

    /**
     * Copies the content of the specified stream into this stream. The specified stream is not
     * modified. Both streams should be open.
     *
     * @param bbos stream to copy bytes from
     * @throws IOException if the stream is not open
     */
    public void writeBytes(ByteBufferOutputStream bbos) throws IOException {
        if (!isOpen || !bbos.isOpen) throw new IOException("Stream closed");

        for (ByteBuffer data : bbos.peek()) {
            copyRemaining(data);
        }
    }

    public void writeChar(int v) throws IOException {
        if (!isOpen) throw new IOException("Stream closed");

        if (currentBuffer.remaining() < Limits.CHAR_SIZE) getNewBuffer();

        currentBuffer.putChar((char) v);
    }

    public void writeChars(String s) throws IOException {
        throw new UnsupportedOperationException();
    }

    public void writeDouble(double v) throws IOException {
        if (!isOpen) throw new IOException("Stream closed");

        if (currentBuffer.remaining() < Limits.DOUBLE_SIZE) getNewBuffer();

        currentBuffer.putDouble(v);
    }

    public void writeFloat(float v) throws IOException {
        if (!isOpen) throw new IOException("Stream closed");

        if (currentBuffer.remaining() < Limits.FLOAT_SIZE) getNewBuffer();

        currentBuffer.putFloat(v);
    }

    public void writeInt(int v) throws IOException {
        if (!isOpen) throw new IOException("Stream closed");

        if (currentBuffer.remaining() < Limits.INT_SIZE) getNewBuffer();

        currentBuffer.putInt(v);
    }

    public void writeLong(long v) throws IOException {
        if (!isOpen) throw new IOException("Stream closed");

        if (currentBuffer.remaining() < Limits.LONG_SIZE) getNewBuffer();

        currentBuffer.putLong(v);
    }

    public void writeShort(int v) throws IOException {
        if (!isOpen) throw new IOException("Stream closed");

        if (currentBuffer.remaining() < Limits.SHORT_SIZE) getNewBuffer();

        currentBuffer.putShort((short) v);
    }

    public void writeUTF(String str) throws IOException {
        write(str.getBytes(StandardCharsets.UTF_8));
    }

    public void writeAscii(String str) throws IOException {
        write(str.getBytes(StandardCharsets.US_ASCII));
    }

    /**
     * Resets the Stream. Previously allocated Buffers are not reused for this Stream.
     *
     * @return ByteBuffer[] previously allocated buffers flipped to the read mode.
     */
    public ByteBuffer[] reset() {
        ByteBuffer[] bbArrayCopy = new ByteBuffer[currentBufferIndex + 1];

        for (int i = 0; i <= currentBufferIndex; ++i) {
            bbArrayCopy[i] = bbArray.get(i);
            bbArrayCopy[i].flip();
        }

        bbArray.clear();
        prevBuffersNumBytes = 0;
        currentBuffer = null;
        currentBufferIndex = 0;

        isOpen = false;

        return bbArrayCopy;
    }

    /**
     * Returns read-only views of the data written so far, without changing the state of the stream.
     * The views share content with the stream.
     *
     * @return ByteBuffer[] buffers in read mode
     */
    public ByteBuffer[] peek() {
        ByteBuffer[] views = new ByteBuffer[currentBufferIndex + 1];
        for (int i = 0; i <= currentBufferIndex; ++i) {
            ByteBuffer b = bbArray.get(i);
            views[i] = b.slice(0, b.position()).asReadOnlyBuffer();
        }
        return views;
    }

    public int numByteBuffers() {
        return bbArray.size();
    }

    public int size() {
        return (isOpen ? (prevBuffersNumBytes + currentBuffer.position()) : (0));
    }

    private void getNewBuffer() {
        // Use the unused tail of a buffer kept by writeBuffer() before allocating new.
        if (currentBufferIndex < bbArray.size() - 1) {
            prevBuffersNumBytes += currentBuffer.position();
            currentBuffer = bbArray.get(++currentBufferIndex);
        } else {
            addBuffer();
        }
    }

    private void addBuffer() {
        addBuffer(bufSize);
    }

    // allocate a buffer which is large enough to store data
    // of specified size
    private void addBuffer(int size) {
        prevBuffersNumBytes += currentBuffer.position();
        int allocationSize = Math.max(size, bufSize);
        currentBuffer = ByteBuffer.allocate(allocationSize);
        bbArray.add(currentBuffer);
        currentBufferIndex++;
    }
}

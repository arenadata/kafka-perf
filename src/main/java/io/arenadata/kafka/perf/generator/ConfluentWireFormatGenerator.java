package io.arenadata.kafka.perf.generator;

import java.nio.ByteBuffer;

public class ConfluentWireFormatGenerator implements MessageGenerator {

    private final MessageGenerator delegate;
    private final int              schemaId;

    public ConfluentWireFormatGenerator(MessageGenerator delegate, int schemaId) {
        this.delegate = delegate;
        this.schemaId = schemaId;
    }

    @Override
    public byte[] generate() {
        byte[] payload = delegate.generate();
        return ByteBuffer.allocate(5 + payload.length)
            .put((byte) 0)
            .putInt(schemaId)
            .put(payload)
            .array();
    }
}

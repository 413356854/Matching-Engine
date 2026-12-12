package com.exchange.bootstrap.tools;

import com.exchange.transport.sbe.MessageHeaderEncoder;
import com.exchange.transport.sbe.OrderStatus;
import com.exchange.transport.sbe.OrderUpdateEncoder;
import java.util.Arrays;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import org.agrona.concurrent.UnsafeBuffer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;

/** Local smoke producer for one SBE OrderUpdate event (mftp.order.events). */
public final class KafkaOrderEventProducerMain {

    private KafkaOrderEventProducerMain() {
    }

    public static void main(String[] args) throws Exception {
        if (args.length < 9) {
            throw new IllegalArgumentException(
                    "usage: <bootstrap> <topic> <orderId> <accountId> <symbolId> <status> "
                            + "<filled> <remaining> <price>");
        }
        String bootstrap = args[0];
        String topic = args[1];
        long orderId = Long.parseLong(args[2]);
        long accountId = Long.parseLong(args[3]);
        int symbolId = Integer.parseInt(args[4]);
        short status = Short.parseShort(args[5]);
        long filled = Long.parseLong(args[6]);
        long remaining = Long.parseLong(args[7]);
        long price = Long.parseLong(args[8]);

        byte[] bytes = new byte[128];
        UnsafeBuffer buffer = new UnsafeBuffer(bytes);
        MessageHeaderEncoder header = new MessageHeaderEncoder();
        OrderUpdateEncoder encoder = new OrderUpdateEncoder().wrapAndApplyHeader(buffer, 0, header);
        encoder.orderId(orderId)
                .accountId(accountId)
                .symbolId(symbolId)
                .status(OrderStatus.get(status))
                .filledQuantity(filled)
                .remainingQuantity(remaining)
                .price(price)
                .timestamp(System.currentTimeMillis());
        byte[] payload = Arrays.copyOf(
                bytes, MessageHeaderEncoder.ENCODED_LENGTH + encoder.encodedLength());

        Properties properties = new Properties();
        properties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        properties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        properties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        properties.put(ProducerConfig.ACKS_CONFIG, "all");
        properties.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        try (KafkaProducer<String, byte[]> producer = new KafkaProducer<>(properties)) {
            producer.send(new ProducerRecord<>(topic, Long.toString(orderId), payload))
                    .get(10, TimeUnit.SECONDS);
            producer.flush();
        }
        System.out.printf("published orderId=%d status=%d to %s%n", orderId, status, topic);
    }
}
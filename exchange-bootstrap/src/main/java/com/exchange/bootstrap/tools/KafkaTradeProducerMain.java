package com.exchange.bootstrap.tools;

import com.exchange.transport.sbe.MessageHeaderEncoder;
import com.exchange.transport.sbe.Side;
import com.exchange.transport.sbe.TradeEncoder;
import java.nio.charset.StandardCharsets;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import org.agrona.concurrent.UnsafeBuffer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;

/**
 * Local smoke producer: publishes one SBE Trade event to a Kafka topic.
 * Usage: KafkaTradeProducerMain <bootstrapServers> <topic> <tradeId> <symbolId> <price> <quantity>
 *        <takerOrderId> <makerOrderId> <takerSide 0|1>
 */
public final class KafkaTradeProducerMain {

    private KafkaTradeProducerMain() {
    }

    public static void main(String[] args) throws Exception {
        if (args.length < 9) {
            throw new IllegalArgumentException(
                    "usage: <bootstrap> <topic> <tradeId> <symbolId> <price> <quantity> "
                            + "<takerOrderId> <makerOrderId> <takerSide>");
        }
        String bootstrap = args[0];
        String topic = args[1];
        long tradeId = Long.parseLong(args[2]);
        int symbolId = Integer.parseInt(args[3]);
        long price = Long.parseLong(args[4]);
        long quantity = Long.parseLong(args[5]);
        long takerOrderId = Long.parseLong(args[6]);
        long makerOrderId = Long.parseLong(args[7]);
        short takerSide = Short.parseShort(args[8]);

        byte[] payload = encodeTrade(tradeId, symbolId, price, quantity, takerOrderId, makerOrderId, takerSide);
        Properties properties = new Properties();
        properties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        properties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        properties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        properties.put(ProducerConfig.ACKS_CONFIG, "all");
        properties.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        try (KafkaProducer<String, byte[]> producer = new KafkaProducer<>(properties)) {
            producer.send(new ProducerRecord<>(topic, Long.toString(tradeId), payload)).get(10, TimeUnit.SECONDS);
            producer.flush();
        }
        System.out.printf("published tradeId=%d to %s%n", tradeId, topic);
    }

    private static byte[] encodeTrade(
            long tradeId, int symbolId, long price, long quantity,
            long takerOrderId, long makerOrderId, short takerSide) {
        byte[] bytes = new byte[128];
        UnsafeBuffer buffer = new UnsafeBuffer(bytes);
        MessageHeaderEncoder header = new MessageHeaderEncoder();
        TradeEncoder encoder = new TradeEncoder().wrapAndApplyHeader(buffer, 0, header);
        encoder.tradeId(tradeId)
                .symbolId(symbolId)
                .price(price)
                .quantity(quantity)
                .takerOrderId(takerOrderId)
                .makerOrderId(makerOrderId)
                .takerSide(Side.get(takerSide))
                .timestamp(System.currentTimeMillis());
        return java.util.Arrays.copyOf(
                bytes, MessageHeaderEncoder.ENCODED_LENGTH + encoder.encodedLength());
    }
}
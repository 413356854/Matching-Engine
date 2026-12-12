package com.exchange.bootstrap.service;

import com.exchange.bootstrap.config.ServiceConfig;
import java.nio.file.Path;

/** Aeron directory/channel and stream-id settings shared by bootstrap services. */
public record AeronSettings(
        Path aeronDir, String channel, int orderRequestStream, int orderReplyStream,
        int accountRequestStream, int accountReplyStream) {

    public static AeronSettings from(ServiceConfig config) {
        return new AeronSettings(
                Path.of(config.get("aeron.dir", "./data/aeron")),
                config.get("aeron.channel", "aeron:ipc"),
                config.getInt("order.request-stream", 1_001),
                config.getInt("order.response-stream", 1_007),
                config.getInt("account.request-stream", 1_002),
                config.getInt("account.response-stream", 1_003));
    }
}
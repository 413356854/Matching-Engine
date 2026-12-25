package com.exchange.common.kafka;

import java.util.Set;
import java.util.regex.Pattern;

/**
 * Kafka topic / consumer-group naming convention:
 * {@code mftp.<module>.<name>[.<qualifier>...]} (e.g. {@code mftp.account.funds}).
 *
 * <p>Only JDK types are used so this class can be shared by exchange-marketdata and
 * exchange-admin without adding framework dependencies to exchange-common.</p>
 */
public final class KafkaTopics {

    public static final String DEFAULT_ROOT_PREFIX = "mftp.";

    /** Allowed business modules (must stay in sync with the development plan, section 4.8). */
    public static final Set<String> MODULES =
            Set.of("account", "order", "trade", "marketdata", "audit", "history", "admin");

    private static final Pattern ROOT_PREFIX_PATTERN = Pattern.compile("[a-z][a-z0-9]*\\.");
    private static final Pattern NAME_PATTERN = Pattern.compile("[a-z0-9]+(\\.[a-z0-9]+)*");

    private final String rootPrefix;

    public KafkaTopics(String rootPrefix) {
        if (rootPrefix == null || !ROOT_PREFIX_PATTERN.matcher(rootPrefix).matches()) {
            throw new IllegalArgumentException(
                    "invalid kafka root prefix (lowercase, must end with '.'): " + rootPrefix);
        }
        this.rootPrefix = rootPrefix;
    }

    public static KafkaTopics defaults() {
        return new KafkaTopics(DEFAULT_ROOT_PREFIX);
    }

    public String rootPrefix() {
        return rootPrefix;
    }

    public String topic(String module, String name) {
        requireModule(module);
        if (name == null || !NAME_PATTERN.matcher(name).matches()) {
            throw new IllegalArgumentException("invalid topic name: " + name);
        }
        return rootPrefix + module + "." + name;
    }

    public String accountFunds() {
        return topic("account", "funds");
    }

    public String orderEvents() {
        return topic("order", "events");
    }

    public String tradeFills() {
        return topic("trade", "fills");
    }

    public String marketdataDepth() {
        return topic("marketdata", "depth");
    }

    public String auditOperations() {
        return topic("audit", "operations");
    }

    public String historyEvents() {
        return topic("history", "events");
    }

    public String adminDlq() {
        return topic("admin", "dlq");
    }

    public String group(String module, String purpose, int version) {
        requireModule(module);
        if (purpose == null || !NAME_PATTERN.matcher(purpose).matches()) {
            throw new IllegalArgumentException("invalid consumer group purpose: " + purpose);
        }
        if (version < 1) {
            throw new IllegalArgumentException("group version must be >= 1: " + version);
        }
        return rootPrefix + module + "." + purpose + ".v" + version;
    }

    /** Fails fast if the topic is outside the project namespace or uses an unknown module. */
    public void validate(String topic) {
        if (topic == null || !topic.startsWith(rootPrefix)) {
            throw new IllegalArgumentException("topic outside project namespace: " + topic);
        }
        String rest = topic.substring(rootPrefix.length());
        int dot = rest.indexOf('.');
        if (dot <= 0 || dot == rest.length() - 1) {
            throw new IllegalArgumentException(
                    "topic must look like " + rootPrefix + "<module>.<name>: " + topic);
        }
        requireModule(rest.substring(0, dot));
        if (!NAME_PATTERN.matcher(rest.substring(dot + 1)).matches()) {
            throw new IllegalArgumentException("invalid topic name segment: " + topic);
        }
    }

    private static void requireModule(String module) {
        if (module == null || !MODULES.contains(module)) {
            throw new IllegalArgumentException("unknown kafka module (allowed " + MODULES + "): " + module);
        }
    }
}

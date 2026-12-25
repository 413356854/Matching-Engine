package com.exchange.wal.metrics;

/** 某一时刻的队列占用快照。 */
public record QueueSnapshot(String name, long size, int capacity, double utilization) {
}

package com.me.seq.protocol;

/** 本模块的精确出站字节。 */
public sealed interface WalOutput permits KafkaWalOutput, AeronWalOutput {

    int kind();
}

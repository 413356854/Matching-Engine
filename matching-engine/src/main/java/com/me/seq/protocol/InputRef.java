package com.me.seq.protocol;

/** 输入引用：恢复时按它取回原始输入。 */
public sealed interface InputRef permits KafkaInputRef, PeerInputRef, AdminInputRef {

    int kind();
}

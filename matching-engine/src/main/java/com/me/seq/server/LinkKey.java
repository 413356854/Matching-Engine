package com.me.seq.server;

/** LOOKUP 索引键：发送模块 + 链路 + linkSeq。 */
public record LinkKey(int module, int linkType, long linkSeq) {
}

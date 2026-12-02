package com.me.seq.server;

import java.nio.file.Path;

/** 一条记录在分段文件里的位置。 */
public record WalRecordLocation(Path segment, long offset, int length, int crc) {
}

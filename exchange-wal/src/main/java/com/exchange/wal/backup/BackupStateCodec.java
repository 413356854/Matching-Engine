package com.exchange.wal.backup;

import com.exchange.common.backup.BackupRecord;

/**
 * Order/Account 备份模式内存记录的明文 JSON 编解码。
 *
 * <p>备份线程把内存记录集写成备份目录下的 {@code xxx.json}：Order 为委托记录集 +
 * matching 订单簿记录集，Account 为余额记录集；要求是明文 JSON，不做 encode。文件内同时
 * 写入 module/slot/walFile/walFileIndex/walSequence 元数据，恢复时校验。</p>
 */
public interface BackupStateCodec {

    /** 将当前内存记录集编码为完整备份文件内容（明文 JSON）。 */
    String encode(BackupRecord record);

    /**
     * 解析备份文件 JSON 并恢复内存记录集；校验 JSON 内元数据与 {@code record} 一致。
     *
     * @return 恢复的内存记录条数
     */
    long decodeAndRestore(String json, BackupRecord record);
}

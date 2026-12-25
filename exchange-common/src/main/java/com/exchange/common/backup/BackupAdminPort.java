package com.exchange.common.backup;

import java.util.List;
import java.util.Optional;

/**
 * Order/Account 备份模式访问备份表的管理端接口。
 *
 * <p>Order/Account 是内存模块，禁止直接连接数据库；备份模式下内存记录集由备份线程写成
 * 备份目录下的明文 JSON 文件，本接口只负责查询/保存该备份文件路径对应的备份记录。
 * 具体实现由 admin 提供的内部 HTTP 接口承载。</p>
 */
public interface BackupAdminPort {

    /** 查询指定模块+Slot 备份表最新一条记录（按 walSequence 最大）。 */
    Optional<BackupRecord> findLatest(BackupModule module, int slot);

    /**
     * 按 walSequence 升序分页查询备份记录（备份文件路径）。
     *
     * @param afterSequence 只返回 walSequence &gt; afterSequence 的记录
     * @param toSequence    可选上界（含）；null 表示不限制
     * @param limit         每页最多返回条数
     */
    List<BackupRecord> listRecords(
            BackupModule module, int slot, long afterSequence, Long toSequence, int limit);

    /**
     * 批量保存备份记录（幂等）：提交的是已落盘的备份 JSON 文件路径及 WAL 位点。
     * 同（module, slot, walSequence）且路径/位点一致视为重复计入 duplicates；
     * 同序列号但内容不一致属于异常，实现方应抛出包含“双重序列号异常”的错误。
     */
    SaveResult saveRecords(List<BackupRecord> records);

    record SaveResult(int saved, int duplicates) {

        public SaveResult {
            if (saved < 0 || duplicates < 0) {
                throw new IllegalArgumentException(
                        "saved/duplicates must be >= 0: " + saved + "/" + duplicates);
            }
        }
    }
}

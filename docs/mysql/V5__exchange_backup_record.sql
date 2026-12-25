-- Order/Account 备份模式内存记录备份表。
-- 备份模式不直接写库：order/account 的备份线程把内存记录集（order 委托/订单簿记录、
-- account 余额记录）写成备份目录下的明文 JSON 文件（xxx.json，不 encode），再由
-- order/account 调度 admin 内部接口把备份文件路径保存到本表；恢复时读取最新记录的
-- 备份文件路径解析 JSON 恢复内存记录，并从备份 WAL 位点继续加载。
-- 每个 (module, slot, wal_sequence) 仅一条记录；同一 WAL 回放位点重复保存时路径/位点
-- 一致视为幂等，内容不一致属于“双重序列号异常”。
CREATE TABLE IF NOT EXISTS exchange_backup_record (
    id BIGINT NOT NULL AUTO_INCREMENT,
    module VARCHAR(16) NOT NULL COMMENT '模块：ORDER/ACCOUNT',
    slot INT NOT NULL COMMENT '模块 Slot 序号（0 起）',
    backup_path VARCHAR(512) NOT NULL COMMENT '内存记录备份 JSON 文件路径（明文 JSON）',
    wal_file VARCHAR(128) NOT NULL COMMENT '备份覆盖到的最后一个 WAL 文件名',
    wal_file_index BIGINT NOT NULL COMMENT '该 WAL 文件在 Slot 文件列表中的索引（0 起）',
    wal_sequence BIGINT NOT NULL COMMENT '备份覆盖到的 Slot WAL 序列号（从 1 起）',
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    PRIMARY KEY (id),
    UNIQUE KEY uk_exchange_backup_record_seq (module, slot, wal_sequence)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_0900_ai_ci
  COMMENT = 'Order/Account 备份模式内存记录备份文件路径';

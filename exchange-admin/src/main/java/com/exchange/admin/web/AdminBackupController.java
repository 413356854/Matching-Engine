package com.exchange.admin.web;

import com.exchange.admin.service.AdminBackupService;
import com.exchange.common.backup.BackupAdminPort;
import com.exchange.common.backup.BackupRecord;
import java.util.List;
import java.util.Optional;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * Order/Account 备份模式内部接口（路径 {@code /internal/backup/**}，不在 {@code /api/**}
 * JWT 鉴权范围内，仅面向本机模块调度）；备份记录为内存记录备份 JSON 文件路径 + WAL 位点：
 * <ul>
 *   <li>{@code GET /internal/backup/latest?module=ORDER&slot=0}：查询备份表最新记录；</li>
 *   <li>{@code GET /internal/backup/records?module=...&slot=...&afterSequence=...&limit=...}：
 *       按序列号升序分页加载备份记录；</li>
 *   <li>{@code POST /internal/backup/records}：批量幂等保存备份记录（提交备份文件路径）。</li>
 * </ul>
 */
@RestController
@RequestMapping("/internal/backup")
public class AdminBackupController {

    private final AdminBackupService service;

    public AdminBackupController(AdminBackupService service) {
        this.service = service;
    }

    @GetMapping("/latest")
    public ResponseEntity<BackupRecord> latest(
            @RequestParam String module,
            @RequestParam int slot) {
        Optional<BackupRecord> latest = service.latest(module, slot);
        return latest.map(ResponseEntity::ok)
                .orElseGet(() -> ResponseEntity.noContent().build());
    }

    @GetMapping("/records")
    public List<BackupRecord> records(
            @RequestParam String module,
            @RequestParam int slot,
            @RequestParam(defaultValue = "0") long afterSequence,
            @RequestParam(required = false) Long toSequence,
            @RequestParam(defaultValue = "1000") int limit) {
        return service.records(module, slot, afterSequence, toSequence, limit);
    }

    @PostMapping("/records")
    public SaveResponse save(@RequestBody SaveRequest request) {
        BackupAdminPort.SaveResult result =
                service.save(request == null ? null : request.records());
        return new SaveResponse(result.saved(), result.duplicates());
    }

    public record SaveRequest(List<BackupRecord> records) {
    }

    public record SaveResponse(int saved, int duplicates) {
    }
}

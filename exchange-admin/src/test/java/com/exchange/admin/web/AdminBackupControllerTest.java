package com.exchange.admin.web;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.exchange.admin.service.AdminBackupService;
import com.exchange.admin.store.AdminStores;
import com.exchange.common.backup.BackupModule;
import com.exchange.common.backup.BackupRecord;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

/** Admin 备份表内部接口：备份文件路径记录的最新查询、分页加载、幂等保存与双重序列号异常。 */
class AdminBackupControllerTest {

    private static final class FakeBackupStore implements AdminStores.BackupStore {
        final List<BackupRecord> records = new ArrayList<>();

        @Override
        public Optional<BackupRecord> findLatest(BackupModule module, int slot) {
            return records.stream()
                    .filter(r -> r.module() == module && r.slot() == slot)
                    .max((a, b) -> Long.compare(a.walSequence(), b.walSequence()));
        }

        @Override
        public List<BackupRecord> list(
                BackupModule module, int slot, long afterSequence, Long toSequence, int limit) {
            return records.stream()
                    .filter(r -> r.module() == module && r.slot() == slot)
                    .filter(r -> r.walSequence() > afterSequence)
                    .filter(r -> toSequence == null || r.walSequence() <= toSequence)
                    .sorted((a, b) -> Long.compare(a.walSequence(), b.walSequence()))
                    .limit(limit)
                    .toList();
        }

        @Override
        public Optional<BackupRecord> findBySequence(
                BackupModule module, int slot, long walSequence) {
            return records.stream()
                    .filter(r -> r.module() == module && r.slot() == slot
                            && r.walSequence() == walSequence)
                    .findFirst();
        }

        @Override
        public void insert(BackupRecord record) {
            records.add(record);
        }
    }

    private static MockMvc mockMvc(FakeBackupStore store) {
        return MockMvcBuilders.standaloneSetup(
                        new AdminBackupController(new AdminBackupService(store)))
                .setControllerAdvice(new ApiExceptionHandler())
                .build();
    }

    @Test
    void savesLoadsLatestAndReturnsDuplicates() throws Exception {
        FakeBackupStore store = new FakeBackupStore();
        MockMvc mvc = mockMvc(store);

        mvc.perform(get("/internal/backup/latest").param("module", "ORDER").param("slot", "0"))
                .andExpect(status().isNoContent());

        String body = "{\"records\":["
                + "{\"module\":\"ORDER\",\"slot\":0,"
                + "\"backupPath\":\"data/backup/order/0/order-0-backup-1.json\","
                + "\"walFile\":\"order-0-wal-1-1.bin\","
                + "\"walFileIndex\":0,\"walSequence\":1},"
                + "{\"module\":\"ORDER\",\"slot\":0,"
                + "\"backupPath\":\"data/backup/order/0/order-0-backup-2.json\","
                + "\"walFile\":\"order-0-wal-1-2.bin\","
                + "\"walFileIndex\":0,\"walSequence\":2}]}";
        mvc.perform(post("/internal/backup/records")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(body))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.saved").value(2))
                .andExpect(jsonPath("$.duplicates").value(0));

        // 同序列号同备份文件路径/位点幂等
        mvc.perform(post("/internal/backup/records")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(body))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.saved").value(0))
                .andExpect(jsonPath("$.duplicates").value(2));

        mvc.perform(get("/internal/backup/latest").param("module", "ORDER").param("slot", "0"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.walSequence").value(2))
                .andExpect(jsonPath("$.walFile").value("order-0-wal-1-2.bin"))
                .andExpect(jsonPath("$.backupPath")
                        .value("data/backup/order/0/order-0-backup-2.json"));

        mvc.perform(get("/internal/backup/records")
                        .param("module", "ORDER").param("slot", "0")
                        .param("afterSequence", "0").param("limit", "10"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[0].walSequence").value(1))
                .andExpect(jsonPath("$[1].walSequence").value(2))
                .andExpect(jsonPath("$[1].backupPath")
                        .value("data/backup/order/0/order-0-backup-2.json"));

        // 同序列号不同备份文件路径 -> 双重序列号异常
        String conflicting = "{\"records\":["
                + "{\"module\":\"ORDER\",\"slot\":0,"
                + "\"backupPath\":\"data/backup/order/0/other.json\","
                + "\"walFile\":\"order-0-wal-1-2.bin\","
                + "\"walFileIndex\":0,\"walSequence\":2}]}";
        mvc.perform(post("/internal/backup/records")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(conflicting))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.message").value(
                        org.hamcrest.Matchers.containsString("双重序列号异常")));
        assertThat(store.records).hasSize(2);
    }

    @Test
    void rejectsInvalidParameters() throws Exception {
        MockMvc mvc = mockMvc(new FakeBackupStore());
        mvc.perform(get("/internal/backup/latest").param("module", "BAD").param("slot", "0"))
                .andExpect(status().isBadRequest());
        mvc.perform(get("/internal/backup/records")
                        .param("module", "ORDER").param("slot", "0").param("limit", "0"))
                .andExpect(status().isBadRequest());
    }
}

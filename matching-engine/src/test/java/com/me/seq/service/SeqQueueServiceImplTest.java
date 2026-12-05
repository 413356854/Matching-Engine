package com.me.seq.service;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.me.account.service.AccountOperationService;
import com.me.account.service.AccountSeqWatermarks;
import com.me.aeron.SeqWatermarkClient;
import com.me.order.service.OrderOperationService;
import com.me.order.service.OrderSeqWatermarks;
import com.me.seq.protocol.AeronWalOutput;
import com.me.seq.protocol.KafkaInputRef;
import com.me.seq.protocol.LinkType;
import com.me.seq.protocol.ModuleId;
import com.me.seq.protocol.RecordType;
import com.me.seq.protocol.WalRecord;
import com.me.seq.protocol.WalRecordCodec;
import com.me.seq.service.impl.SeqQueueServiceImpl;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

/** 序列号队列同步：关闭 → 清空 → 缺口回补 → 打开开关，以及模块标记的“最后一个触发”。 */
@ExtendWith(MockitoExtension.class)
class SeqQueueServiceImplTest {

    @Mock
    private AccountOperationService accountOperationService;
    @Mock
    private OrderOperationService orderOperationService;
    @Mock
    private AccountSeqWatermarks accountSeqWatermarks;
    @Mock
    private OrderSeqWatermarks orderSeqWatermarks;
    @Mock
    private SeqWatermarkClient seqClient;

    private SeqQueueServiceImpl service;

    @BeforeEach
    void setUp() {
        service = new SeqQueueServiceImpl(accountOperationService, orderOperationService,
                accountSeqWatermarks, orderSeqWatermarks, seqClient);
    }

    @Test
    void clearClosesBothModulesBeforeClearingQueues() {
        service.clearQueues();

        verify(accountOperationService).setQueueEnabled(false);
        verify(orderOperationService).setQueueEnabled(false);
        verify(accountOperationService).clearQueueMessages();
        verify(orderOperationService).clearQueueMessages();
        assertFalse(service.synchronizedQueues());
    }

    @Test
    void synchronizationWaitsForLastModuleMarker() {
        service.clearQueues();

        service.synchronizeQueues(ModuleId.ACCOUNT);

        verify(accountOperationService, never()).setQueueEnabled(true);
        verify(orderOperationService, never()).setQueueEnabled(true);
        assertFalse(service.synchronizedQueues());

        service.synchronizeQueues(ModuleId.ORDER);

        verify(accountOperationService).setQueueEnabled(true);
        verify(orderOperationService).setQueueEnabled(true);
        assertTrue(service.synchronizedQueues());
    }

    @Test
    void backfillsThreeQueueGapsFromWalBeforeOpeningGates() {
        // freeze: order 2 > account 1；settle: order 1 > account 0；ack: account 1 > order 0。
        when(orderSeqWatermarks.sendFreezeSeq()).thenReturn(2L);
        when(accountSeqWatermarks.recvFreezeSeq()).thenReturn(1L);
        when(orderSeqWatermarks.sendSettleSeq()).thenReturn(1L);
        when(accountSeqWatermarks.recvSettleSeq()).thenReturn(0L);
        when(accountSeqWatermarks.sendFreezeAckSeq()).thenReturn(1L);
        when(orderSeqWatermarks.recvFreezeAckSeq()).thenReturn(0L);

        WalRecord freeze = record(ModuleId.ORDER, LinkType.FREEZE, 2, 2, 2002);
        WalRecord settle = record(ModuleId.ORDER, LinkType.SETTLE, 1, 1, 2004);
        WalRecord ack = record(ModuleId.ACCOUNT, LinkType.FREEZE_ACK, 1, 1, 2003);
        when(seqClient.readLinkRange(eq(ModuleId.ORDER), eq(LinkType.FREEZE), eq(2L), eq(2L),
                anyInt(), anyInt()))
                .thenReturn(List.of(WalRecordCodec.encode(freeze)));
        when(seqClient.readLinkRange(eq(ModuleId.ORDER), eq(LinkType.SETTLE), eq(1L), eq(1L),
                anyInt(), anyInt()))
                .thenReturn(List.of(WalRecordCodec.encode(settle)));
        when(seqClient.readLinkRange(eq(ModuleId.ACCOUNT), eq(LinkType.FREEZE_ACK), eq(1L),
                eq(1L), anyInt(), anyInt()))
                .thenReturn(List.of(WalRecordCodec.encode(ack)));

        service.clearQueues();
        service.synchronizeQueues(ModuleId.ACCOUNT);
        service.synchronizeQueues(ModuleId.ORDER);

        @SuppressWarnings("unchecked")
        ArgumentCaptor<List<WalRecord>> freezeCaptor = ArgumentCaptor.forClass(List.class);
        verify(orderOperationService).republishFreezeFrames(freezeCaptor.capture());
        assertEquals(2L, freezeCaptor.getValue().get(0).linkSeq());

        @SuppressWarnings("unchecked")
        ArgumentCaptor<List<WalRecord>> settleCaptor = ArgumentCaptor.forClass(List.class);
        verify(orderOperationService).republishSettleFrames(settleCaptor.capture());
        assertEquals(1L, settleCaptor.getValue().get(0).linkSeq());

        @SuppressWarnings("unchecked")
        ArgumentCaptor<List<WalRecord>> ackCaptor = ArgumentCaptor.forClass(List.class);
        verify(accountOperationService).republishFreezeAckFrames(ackCaptor.capture());
        assertEquals(1L, ackCaptor.getValue().get(0).linkSeq());

        verify(accountOperationService).setQueueEnabled(true);
        verify(orderOperationService).setQueueEnabled(true);
        assertTrue(service.synchronizedQueues());
    }

    @Test
    void alignedWatermarksDoNotReadWal() {
        service.clearQueues();
        service.synchronizeQueues(ModuleId.ACCOUNT);
        service.synchronizeQueues(ModuleId.ORDER);

        verify(orderOperationService, never()).republishFreezeFrames(anyList());
        verify(orderOperationService, never()).republishSettleFrames(anyList());
        verify(accountOperationService, never()).republishFreezeAckFrames(anyList());
        verify(seqClient, never()).readLinkRange(
                org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.anyLong(), org.mockito.ArgumentMatchers.anyLong(),
                anyInt(), anyInt());
    }

    @Test
    void rejectsSenderWatermarkBehindReceiver() {
        when(orderSeqWatermarks.sendFreezeSeq()).thenReturn(0L);
        when(accountSeqWatermarks.recvFreezeSeq()).thenReturn(1L);

        service.clearQueues();
        service.synchronizeQueues(ModuleId.ACCOUNT);

        assertThrows(IllegalStateException.class,
                () -> service.synchronizeQueues(ModuleId.ORDER));
    }

    @Test
    void lifecycleOpensGatesWhenReplayDidNotRun() {
        service.start();

        verify(accountOperationService).setQueueEnabled(true);
        verify(orderOperationService).setQueueEnabled(true);
        assertTrue(service.synchronizedQueues());
    }

    private static WalRecord record(ModuleId module, LinkType linkType, long opSeq,
                                    long linkSeq, int streamId) {
        return new WalRecord(module.id(), RecordType.INPUT_APPLIED.id(), linkType.id(), opSeq, linkSeq, 0, new KafkaInputRef(1, 0, opSeq), List.of(new AeronWalOutput(streamId, linkSeq, 0, 1, new byte[]{1, 2, 3})));
    }
}

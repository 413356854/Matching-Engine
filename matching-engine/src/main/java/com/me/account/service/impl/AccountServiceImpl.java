package com.me.account.service.impl;

import com.me.account.dto.AccountApplyResult;
import com.me.account.dto.FundsCommand;
import com.me.account.dto.TradeSettleResult;
import com.me.account.dto.TradeSettlementCommand;
import com.me.account.service.AccountSeqWatermarks;
import com.me.account.service.AccountService;
import com.me.account.sharding.AccountSharding;
import com.me.account.vo.AccountView;
import com.me.shared.event.FundsFlowEvent;
import com.me.shared.event.FundsLogType;
import com.me.shared.event.FundsOp;
import com.me.shared.time.CachedClock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;
import org.springframework.stereotype.Service;

/**
 * 内存账户实现。
 *
 * <p>余额按 (userId, currency) 保存在 {@link ConcurrentHashMap} 中，每个账户包含
 * {@code available} / {@code frozen} / {@code seq}，不落库、不落盘；进程重启后余额清零。
 *
 * <p>账户操作只根据 {@link FundsLogType#op()} 得到的 {@link FundsOp} 执行，
 * 不按具体日志类型分支；新增业务日志类型无需修改本类。
 *
 * <p><b>演示版重投语义</b>：不做 requestId 级别的防重缓存。Kafka 事务回滚后的重投会再次
 * 执行命令；同一充值/冻结可能二次入账，同一结算可能因余额已变化而被拒绝或重复扣减。
 * 这是演示版的取舍，后续补持久化备份与内存状态恢复后再实现幂等/重放。
 */
@Service
public class AccountServiceImpl implements AccountService {

    /**
     * 按 userId slot 分片的账户写锁，共 {@link AccountSharding#SLOTS} 把。
     *
     * <p>正常链路上，{@code AccountOperationService} 的全局批次锁已保证任一时刻只有一个
     * 批次在执行，批内又按 {@code slot(userId)} 分组（同一 slot 由单线程处理），因此这些
     * 槽锁基本不会被争用。保留它们有两个原因：
     * <ul>
     *   <li>{@code settle} 防御性支持多用户命令时，同一批次内按第一腿 slot 分组的两个
     *       工作线程仍可能同时触及另一个 slot；按升序加锁、降序解锁避免丢失更新和死锁；</li>
     *   <li>{@code AccountService} 是模块内可直接调用的 service 接口，写操作必须自我保证
     *       线程安全，不能依赖调用方恰好只提交一个批次。</li>
     * </ul>
     */
    private final ReentrantLock[] accountLocks = newLocks();

    private final ConcurrentHashMap<AccountKey, Balance> balances = new ConcurrentHashMap<>();

    /** userId → 已开立账户的币种集合，用于按用户查询余额时避免全量扫描。 */
    private final ConcurrentHashMap<Long, Set<String>> currenciesByUser = new ConcurrentHashMap<>();

    /** 账户序列对象：每条资金流水的 eventId 从 {@link AccountSeqWatermarks#nextFlowId()} 取。 */
    private final AccountSeqWatermarks seqWatermarks;

    public AccountServiceImpl(AccountSeqWatermarks seqWatermarks) {
        this.seqWatermarks = seqWatermarks;
    }

    @Override
    public AccountApplyResult apply(FundsCommand command) {
        String invalidReason = validate(command);
        if (invalidReason != null) {
            return AccountApplyResult.rejected(invalidReason);
        }

        AccountKey key = new AccountKey(command.userId(), command.currency());
        ReentrantLock lock = accountLocks[AccountSharding.slot(command.userId())];
        lock.lock();
        try {
            return applyLocked(command, key);
        } finally {
            lock.unlock();
        }
    }

    private AccountApplyResult applyLocked(FundsCommand command, AccountKey key) {
        FundsLogType logType = command.logType();
        FundsOp op = logType.op();

        // 同一 userId slot 的写操作已由槽锁串行，可以直接 get/创建后就地修改 Balance。
        Balance account = balances.get(key);
        if (account == null) {
            account = new Balance(0L, 0L, 0L);
            balances.put(key, account);
            // 币种索引只在账户首次创建时维护；已存在的 (userId, currency) 一定已在集合中。
            Set<String> currencies = currenciesByUser.computeIfAbsent(
                    command.userId(), userId -> ConcurrentHashMap.newKeySet());
            currencies.add(key.currency());
        }

        Instant occurredAt = CachedClock.now();

        // 先构造事件并记录 before，applyOp 成功后回填 after。
        FundsFlowEvent event = new FundsFlowEvent(
                // eventId 取账户序列对象的全局流水号，不做字符串拼接。
                seqWatermarks.nextFlowId(),
                command.requestId(),
                command.userId(),
                command.currency(),
                logType,
                command.amount(),
                occurredAt);
        event.setBeforeAmount(account.available(), account.frozen());

        try {
            applyOp(account, op, command.amount());
        } catch (InsufficientAvailableBalanceException e) {
            return AccountApplyResult.rejected("INSUFFICIENT_AVAILABLE_BALANCE");
        } catch (InsufficientFrozenBalanceException e) {
            return AccountApplyResult.rejected("INSUFFICIENT_FROZEN_BALANCE");
        } catch (ArithmeticException e) {
            return AccountApplyResult.rejected("AMOUNT_OVERFLOW");
        }

        event.setAfterAmount(account.available(), account.frozen(), account.seq());

        return AccountApplyResult.success(event);
    }

    @Override
    public TradeSettleResult settle(TradeSettlementCommand command) {
        String invalidReason = validateSettlement(command);
        if (invalidReason != null) {
            return TradeSettleResult.rejected(invalidReason);
        }

        int[] slots = settlementSlots(command);

        lockSlots(slots);
        try {
            return settleLocked(command);
        } finally {
            unlockSlots(slots);
        }
    }

    private static ReentrantLock[] newLocks() {
        ReentrantLock[] locks = new ReentrantLock[AccountSharding.SLOTS];
        for (int i = 0; i < locks.length; i++) {
            locks[i] = new ReentrantLock();
        }
        return locks;
    }

    /**
     * 命令涉及的去重 slot，按升序排列。
     *
     * <p>拆分后的清算命令只含一个用户，通常返回 1 个 slot；保留多 slot 逻辑是为了
     * 对未拆分的命令仍然保持"升序加锁、降序解锁"的死锁约束。
     */
    private static int[] settlementSlots(TradeSettlementCommand command) {
        int[] slots = new int[command.legs().size()];
        int count = 0;
        for (TradeSettlementCommand.SettlementLeg leg : command.legs()) {
            int slot = AccountSharding.slot(leg.userId());
            int pos = 0;
            while (pos < count && slots[pos] < slot) {
                pos++;
            }
            if (pos < count && slots[pos] == slot) {
                continue;
            }
            System.arraycopy(slots, pos, slots, pos + 1, count - pos);
            slots[pos] = slot;
            count++;
        }
        return Arrays.copyOf(slots, count);
    }

    private void lockSlots(int[] slots) {
        for (int slot : slots) {
            accountLocks[slot].lock();
        }
    }

    private void unlockSlots(int[] slots) {
        for (int i = slots.length - 1; i >= 0; i--) {
            accountLocks[slots[i]].unlock();
        }
    }

    /**
     * 在涉及的账户锁内顺序执行一条结算消息的全部资金腿。
     *
     * <p>多腿命令先在账户的 {@code pre} 字段上预校验，全部成功后才正式写真实余额，
     * 因此任一腿余额不足时整条结算消息不会产生任何余额变化。
     */
    private TradeSettleResult settleLocked(TradeSettlementCommand command) {
        // 单腿是撮合清算的绝对主流，直接原地修改账户；多腿必须保持“全部成功才生效”的
        // 原子性，走 pre 字段预校验路径（只分配 map + 每腿 Balance 引用数组，不复制账户）。
        if (command.legs().size() == 1) {
            return settleSingleLeg(command);
        }
        return settleMultiLeg(command);
    }

    /** 单腿清算：get/创建账户 → 构造事件 → applyOp 原地修改 → 回填 after。 */
    private TradeSettleResult settleSingleLeg(TradeSettlementCommand command) {
        List<FundsFlowEvent> flowEvents = new ArrayList<>(command.legs().size());
        Instant occurredAt = CachedClock.now();

        for (TradeSettlementCommand.SettlementLeg leg : command.legs()) {
            AccountKey key = new AccountKey(leg.userId(), leg.currency());
            // 槽锁内可直接就地修改账户，不再维护 working 副本。
            Balance account = balances.get(key);
            if (account == null) {
                account = new Balance(0L, 0L, 0L);
                balances.put(key, account);
                // 币种索引只在账户首次创建时维护。
                Set<String> currencies = currenciesByUser.computeIfAbsent(
                        leg.userId(), userId -> ConcurrentHashMap.newKeySet());
                currencies.add(leg.currency());
            }

            // 先构造事件并记录 before，applyOp 成功后回填 after。
            FundsFlowEvent event = new FundsFlowEvent(
                    // eventId 取账户序列对象的全局流水号，不做字符串拼接。
                    seqWatermarks.nextFlowId(),
                    command.requestId(),
                    leg.userId(),
                    leg.currency(),
                    leg.logType(),
                    leg.amount(),
                    occurredAt);
            event.setBeforeAmount(account.available(), account.frozen());

            try {
                applyOp(account, leg.logType().op(), leg.amount());
            } catch (InsufficientAvailableBalanceException e) {
                return TradeSettleResult.rejected("INSUFFICIENT_AVAILABLE_BALANCE");
            } catch (InsufficientFrozenBalanceException e) {
                return TradeSettleResult.rejected("INSUFFICIENT_FROZEN_BALANCE");
            } catch (ArithmeticException e) {
                return TradeSettleResult.rejected("AMOUNT_OVERFLOW");
            }

            event.setAfterAmount(account.available(), account.frozen(), account.seq());

            flowEvents.add(event);
        }

        return TradeSettleResult.success(flowEvents);
    }

    /**
     * 多腿清算：第一遍收集账户并把 pre 快照重置为真实余额；第二遍只在
     * {@code Balance.preAvailable/preFrozen} 上顺序执行全部腿，任何一腿透支或溢出就整单
     * 拒绝；全部通过后才在第三遍正式修改真实账户并构造流水事件。
     *
     * <p>这样不需要为每个账户复制 {@code Balance} 对象，也不存在“部分腿已生效”的中间态：
     * 预校验失败时真实余额和 seq 都没有变化，新账户也不会写入 {@code balances}。
     */
    private TradeSettleResult settleMultiLeg(TradeSettlementCommand command) {
        List<TradeSettlementCommand.SettlementLeg> legs = command.legs();
        int legCount = legs.size();
        Balance[] legAccounts = new Balance[legCount];
        Map<AccountKey, Balance> accounts = new LinkedHashMap<>();
        List<FundsFlowEvent> flowEvents = new ArrayList<>(legCount);
        Instant occurredAt = CachedClock.now();

        // 第一遍：收集涉及账户；同一账户只读取 / 重置一次 pre 快照。
        for (int i = 0; i < legCount; i++) {
            TradeSettlementCommand.SettlementLeg leg = legs.get(i);
            AccountKey key = new AccountKey(leg.userId(), leg.currency());
            Balance account = accounts.get(key);
            if (account == null) {
                account = balances.get(key);
                if (account == null) {
                    account = new Balance(0L, 0L, 0L);
                }
                account.resetPre();
                accounts.put(key, account);
            }
            legAccounts[i] = account;
        }

        // 第二遍：只在 pre 字段上做原子性校验，真实余额 / seq 保持不变。
        for (int i = 0; i < legCount; i++) {
            TradeSettlementCommand.SettlementLeg leg = legs.get(i);
            try {
                applyOp(legAccounts[i], leg.logType().op(), leg.amount(), true);
            } catch (InsufficientAvailableBalanceException e) {
                return TradeSettleResult.rejected("INSUFFICIENT_AVAILABLE_BALANCE");
            } catch (InsufficientFrozenBalanceException e) {
                return TradeSettleResult.rejected("INSUFFICIENT_FROZEN_BALANCE");
            } catch (ArithmeticException e) {
                return TradeSettleResult.rejected("AMOUNT_OVERFLOW");
            }
        }

        // 第三遍：预校验已保证不会失败，正式修改真实账户并生成流水事件。
        for (int i = 0; i < legCount; i++) {
            TradeSettlementCommand.SettlementLeg leg = legs.get(i);
            Balance account = legAccounts[i];

            FundsFlowEvent event = new FundsFlowEvent(
                    // eventId 取账户序列对象的全局流水号，不做字符串拼接。
                    seqWatermarks.nextFlowId(),
                    command.requestId(),
                    leg.userId(),
                    leg.currency(),
                    leg.logType(),
                    leg.amount(),
                    occurredAt);
            event.setBeforeAmount(account.available(), account.frozen());

            applyOp(account, leg.logType().op(), leg.amount());

            event.setAfterAmount(account.available(), account.frozen(), account.seq());

            flowEvents.add(event);
        }

        // 已有账户在第三遍已就地修改；只有新账户需要写入 balances 并维护币种索引。
        for (Map.Entry<AccountKey, Balance> entry : accounts.entrySet()) {
            AccountKey key = entry.getKey();
            if (balances.get(key) == null) {
                balances.put(key, entry.getValue());
                Set<String> currencies = currenciesByUser.computeIfAbsent(
                        key.userId(), userId -> ConcurrentHashMap.newKeySet());
                currencies.add(key.currency());
            }
        }

        return TradeSettleResult.success(flowEvents);
    }

    private String validateSettlement(TradeSettlementCommand command) {
        if (command == null) {
            return "COMMAND_IS_NULL";
        }
        if (command.requestId() == null || command.requestId().isBlank()) {
            return "REQUEST_ID_REQUIRED";
        }
        // 市价买入预算退款只关联一笔委托：tradeId / makerOrderId 为 0 表示非成交清算。
        if (command.tradeId() < 0) {
            return "TRADE_ID_INVALID";
        }
        if (command.symbol() == null || command.symbol().isBlank()) {
            return "SYMBOL_REQUIRED";
        }
        if (command.takerOrderId() <= 0 || command.makerOrderId() < 0) {
            return "ORDER_ID_INVALID";
        }
        if (command.legs().isEmpty()) {
            return "LEGS_REQUIRED";
        }
        for (TradeSettlementCommand.SettlementLeg leg : command.legs()) {
            if (leg == null) {
                return "LEG_IS_NULL";
            }
            if (leg.userId() <= 0) {
                return "USER_ID_INVALID";
            }
            if (leg.currency() == null || leg.currency().isBlank()) {
                return "CURRENCY_REQUIRED";
            }
            if (leg.logType() == null) {
                return "LOG_TYPE_REQUIRED";
            }
            if (leg.amount() <= 0) {
                return "AMOUNT_INVALID";
            }
        }
        return null;
    }

    @Override
    public AccountView view(long userId, String currency) {
        String normalized = normalizeCurrency(currency);
        Balance balance = normalized == null ? null : balances.get(new AccountKey(userId, normalized));
        if (balance == null) {
            return new AccountView(userId, normalized, 0L, 0L, 0L);
        }
        return new AccountView(userId, normalized, balance.available(), balance.frozen(), balance.seq());
    }

    @Override
    public List<AccountView> listBalances(long userId) {
        Set<String> currencies = currenciesByUser.get(userId);
        if (currencies == null) {
            return List.of();
        }
        return currencies.stream()
                .map(currency -> view(userId, currency))
                .sorted(Comparator.comparing(AccountView::currency))
                .toList();
    }

    @Override
    public List<AccountView> snapshotAccounts() {
        List<AccountView> views = new ArrayList<>(balances.size());
        balances.forEach((key, balance) -> views.add(new AccountView(
                key.userId(), key.currency(), balance.available(), balance.frozen(),
                balance.seq())));
        views.sort(Comparator.comparingLong(AccountView::userId)
                .thenComparing(AccountView::currency));
        return List.copyOf(views);
    }

    @Override
    public void restoreAccounts(List<AccountView> accounts) {
        if (accounts == null) {
            throw new IllegalArgumentException("accounts must not be null");
        }
        ConcurrentHashMap<AccountKey, Balance> restored = new ConcurrentHashMap<>();
        ConcurrentHashMap<Long, Set<String>> restoredCurrencies = new ConcurrentHashMap<>();
        for (AccountView account : accounts) {
            if (account == null) {
                throw new IllegalArgumentException("snapshot account must not be null");
            }
            String currency = normalizeCurrency(account.currency());
            if (account.userId() <= 0 || currency == null || currency.isBlank()) {
                throw new IllegalArgumentException("invalid snapshot account: " + account);
            }
            if (account.available() < 0 || account.frozen() < 0 || account.seq() < 0) {
                throw new IllegalArgumentException("negative snapshot account balance: " + account);
            }
            AccountKey key = new AccountKey(account.userId(), currency);
            Balance balance = new Balance(account.available(), account.frozen(), account.seq());
            if (restored.putIfAbsent(key, balance) != null) {
                throw new IllegalArgumentException("duplicate snapshot account: userId="
                        + account.userId() + ", currency=" + currency);
            }
            restoredCurrencies
                    .computeIfAbsent(account.userId(), userId -> ConcurrentHashMap.newKeySet())
                    .add(currency);
        }
        balances.clear();
        balances.putAll(restored);
        currenciesByUser.clear();
        currenciesByUser.putAll(restoredCurrencies);
    }

    /** 正式修改真实余额（apply / 单腿结算 / 多腿结算的提交阶段）。 */
    private void applyOp(Balance account, FundsOp op, long amount) {
        applyOp(account, op, amount, false);
    }

    /**
     * 按原子操作类型修改余额；余额不足时抛出异常，调用方不会写入变更。
     *
     * <p>{@code pre=true} 时只改 {@code preAvailable/preFrozen} 做多腿原子性预校验，
     * 不推进真实余额和 seq；{@code pre=false} 时才是正式执行。
     */
    private void applyOp(Balance account, FundsOp op, long amount, boolean pre) {
        long available = pre ? account.preAvailable() : account.available();
        long frozen = pre ? account.preFrozen() : account.frozen();

        switch (op) {
            case AVAILABLE_CREDIT -> available = Math.addExact(available, amount);
            case AVAILABLE_DEBIT -> {
                requireAvailable(available, amount);
                available = Math.subtractExact(available, amount);
            }
            case FROZEN_CREDIT -> frozen = Math.addExact(frozen, amount);
            case FROZEN_DEBIT -> {
                requireFrozen(frozen, amount);
                frozen = Math.subtractExact(frozen, amount);
            }
            case AVAILABLE_TO_FROZEN -> {
                requireAvailable(available, amount);
                available = Math.subtractExact(available, amount);
                frozen = Math.addExact(frozen, amount);
            }
            case FROZEN_TO_AVAILABLE -> {
                requireFrozen(frozen, amount);
                frozen = Math.subtractExact(frozen, amount);
                available = Math.addExact(available, amount);
            }
            default -> throw new IllegalArgumentException("unsupported funds op: " + op);
        }
        if (pre) {
            account.setPre(available, frozen);
        } else {
            account.set(available, frozen, account.seq() + 1);
        }
    }

    private void requireAvailable(long available, long amount) {
        if (available < amount) {
            throw new InsufficientAvailableBalanceException();
        }
    }

    private void requireFrozen(long frozen, long amount) {
        if (frozen < amount) {
            throw new InsufficientFrozenBalanceException();
        }
    }

    private String validate(FundsCommand command) {
        if (command == null) {
            return "COMMAND_IS_NULL";
        }
        if (command.requestId() == null || command.requestId().isBlank()) {
            return "REQUEST_ID_REQUIRED";
        }
        if (command.userId() <= 0) {
            return "USER_ID_INVALID";
        }
        if (command.currency() == null || command.currency().isBlank()) {
            return "CURRENCY_REQUIRED";
        }
        if (command.logType() == null) {
            return "LOG_TYPE_REQUIRED";
        }
        if (command.amount() <= 0) {
            return "AMOUNT_INVALID";
        }
        return null;
    }

    private String normalizeCurrency(String currency) {
        return currency == null ? null : currency.strip().toUpperCase(Locale.ROOT);
    }

    private record AccountKey(long userId, String currency) {
    }

    /**
     * 可变账户余额：热路径直接在原对象上 get → applyOp → set，避免每次操作分配新对象。
     *
     * <p>字段用 volatile 保证 REST 查询线程能看到写线程的最新值；一次 {@link #set} 的
     * 三个字段不是原子快照，查询可能读到跨版本的组合，属于可接受的最終一致口径。
     *
     * <p>{@code preAvailable} / {@code preFrozen} 只给多腿结算做原子性预校验：先在 pre
     * 字段上顺序执行全部腿，全部通过后再改真实字段。pre 字段只在账户槽锁内读写，
     * 不需要 volatile，也不参与对外查询。
     */
    private static final class Balance {

        private volatile long available;
        private volatile long frozen;
        private volatile long seq;

        /** 多腿结算预校验用的可用余额。 */
        private long preAvailable;
        /** 多腿结算预校验用的冻结余额。 */
        private long preFrozen;

        private Balance(long available, long frozen, long seq) {
            this.available = available;
            this.frozen = frozen;
            this.seq = seq;
        }

        long available() {
            return available;
        }

        long frozen() {
            return frozen;
        }

        long seq() {
            return seq;
        }

        long preAvailable() {
            return preAvailable;
        }

        long preFrozen() {
            return preFrozen;
        }

        /** 多腿结算开始前，把 pre 快照重置为当前真实余额。 */
        void resetPre() {
            preAvailable = available;
            preFrozen = frozen;
        }

        void setPre(long available, long frozen) {
            this.preAvailable = available;
            this.preFrozen = frozen;
        }

        void set(long available, long frozen, long seq) {
            this.available = available;
            this.frozen = frozen;
            this.seq = seq;
        }
    }

    private static final class InsufficientAvailableBalanceException extends RuntimeException {
        private InsufficientAvailableBalanceException() {
            super(null, null, false, false);
        }
    }

    private static final class InsufficientFrozenBalanceException extends RuntimeException {
        private InsufficientFrozenBalanceException() {
            super(null, null, false, false);
        }
    }
}

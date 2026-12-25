package com.exchange.common.trace;

import java.util.Arrays;

/**
 * 一次分层计时作用域，必须通过 try-with-resources 关闭。
 *
 * <p>同一线程内的嵌套作用域自动形成父子关系：子作用域耗时从父作用域的独占耗时中扣除。
 * 关闭时记录当前阶段的 inclusive/exclusive 耗时。</p>
 */
public final class TraceScope implements AutoCloseable {

    public static final TraceScope NOOP = new TraceScope(null, 0L, false);

    private static final ThreadLocal<FrameStack> STACK =
            ThreadLocal.withInitial(FrameStack::new);

    private final String stage;
    private final long startNanos;
    private final boolean active;
    private final boolean root;
    private long childNanos;
    private boolean closed;

    private TraceScope(String stage, long startNanos, boolean root) {
        this.stage = stage;
        this.startNanos = startNanos;
        this.active = stage != null;
        this.root = root;
    }

    static TraceScope start(String stage) {
        if (stage == null || stage.isBlank()) {
            throw new IllegalArgumentException("stage must not be blank");
        }
        TraceScope scope = new TraceScope(stage, System.nanoTime(), false);
        STACK.get().push(scope);
        return scope;
    }

    static TraceScope startRoot(String stage) {
        if (stage == null || stage.isBlank()) {
            throw new IllegalArgumentException("stage must not be blank");
        }
        TraceScope scope = new TraceScope(stage, System.nanoTime(), true);
        STACK.get().push(scope);
        return scope;
    }

    @Override
    public void close() {
        if (!active || closed) {
            return;
        }
        closed = true;
        long inclusive = System.nanoTime() - startNanos;
        long exclusive = Math.max(0L, inclusive - childNanos);
        Trace.recordScope(stage, inclusive, exclusive);
        TraceScope parent = STACK.get().pop(this);
        if (parent != null) {
            parent.childNanos += inclusive;
        } else if (root) {
            Trace.deactivateRoot();
        }
    }

    private static final class FrameStack {

        private TraceScope[] frames = new TraceScope[16];
        private int size;

        void push(TraceScope scope) {
            if (size == frames.length) {
                frames = Arrays.copyOf(frames, frames.length * 2);
            }
            frames[size++] = scope;
        }

        TraceScope pop(TraceScope scope) {
            if (size == 0 || frames[size - 1] != scope) {
                return null;
            }
            frames[--size] = null;
            return size == 0 ? null : frames[size - 1];
        }
    }
}

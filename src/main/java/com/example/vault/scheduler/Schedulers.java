package com.example.vault.scheduler;

import fun.bm.mili.api.CancellableTask;
import fun.bm.mili.api.EntityOrphanedException;
import fun.bm.mili.api.EntityTaskContext;
import fun.bm.mili.api.Mili;
import fun.bm.mili.api.Scheduler;
import org.bukkit.Bukkit;
import org.bukkit.Location;
import org.bukkit.entity.Entity;
import org.bukkit.plugin.Plugin;
import org.bukkit.scheduler.BukkitTask;

import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CopyOnWriteArraySet;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

/**
 * 统一调度入口：Vault 2.0 (LMili) 的所有异步 / 延迟 / 周期 / 区域任务都在这里收口。
 *
 * <p>为什么需要它：LMili 没有「主线程」，全局串行点是全局 tick 线程；worker 线程
 * （{@code runAsync}）不允许调用任何 Bukkit API。把调度集中到一个类，业务代码只依赖
 * 这里的语义方法，后续调整 API 层级或修 bug 都只改一处。
 *
 * <p>实现要点：
 * <ul>
 *   <li>{@code async*} 走 {@code Mili.scheduler()} 的完整版 API（真实延迟队列，等待期间不占线程）；</li>
 *   <li>{@code sync*} 走 {@code Bukkit.getScheduler().runTask}，由服务端桥接落到全局 tick 线程；
 *       已在该线程时直接执行，少一跳；</li>
 *   <li>周期任务一律是「本轮结束后才排下一轮」的自重排递归链，单轮耗时超过周期也不会叠加并发；</li>
 *   <li>调度器未就绪（启动早期）时周期服务一律挂起、就绪后自动恢复；桥接在该窗口会把任务内联派发，
 *       自重排链一旦进入就会同栈递归直至 StackOverflowError；</li>
 *   <li>所有返回的句柄都会被追踪，插件关闭时可一键撤销。</li>
 * </ul>
 */
public final class Schedulers {

    /** 实体任务回调：允许抛异常（含受检的 EntityOrphanedException），由本工具统一消化。 */
    @FunctionalInterface
    public interface EntityAction {
        void run(EntityTaskContext ctx) throws Exception;
    }

    private static final long GATE_POLL_MILLIS = 25L;
    private static final long GATE_TIMEOUT_MILLIS = 60_000L;

    private final Plugin plugin;
    private final Set<CancellableTask> tracked = new CopyOnWriteArraySet<>();
    private final List<ParkedService> parked = new CopyOnWriteArrayList<>();
    private final AtomicBoolean gateRunning = new AtomicBoolean(false);
    private final AtomicBoolean degradedWarned = new AtomicBoolean(false);

    private Schedulers(Plugin plugin) {
        this.plugin = plugin;
    }

    public static Schedulers of(Plugin plugin) {
        return new Schedulers(plugin);
    }

    // ------------------------------------------------------------- async

    /** 异步执行一次（数据库、文件、网络等阻塞操作）。回调里禁止调用 Bukkit API。 */
    public CancellableTask async(Runnable runnable) {
        Scheduler scheduler = mili();
        if (scheduler != null) {
            CancellableTask handle = scheduler.runAsyncCancellable(runnable);
            track(handle);
            return handle;
        }
        fallback("async", () -> {
            try {
                Bukkit.getScheduler().runTaskAsynchronously(plugin, runnable);
            } catch (Throwable t) {
                plugin.getLogger().warning("LMili 调度器未就绪且 Bukkit 桥接不可用，async 任务未提交: " + t);
            }
        });
        return CancellableTask.NONE;
    }

    /** 真实延迟队列：到期才执行，等待期间不占任何工作线程。 */
    public CancellableTask asyncDelayed(long delay, TimeUnit unit, Runnable runnable) {
        long millis = Math.max(0L, unit.toMillis(delay));
        Scheduler scheduler = mili();
        if (scheduler != null) {
            CancellableTask handle = scheduler.runDelayedCancellable(runnable, millis, TimeUnit.MILLISECONDS);
            track(handle);
            return handle;
        }
        fallback("delayed", () -> {
            try {
                Bukkit.getScheduler().runTaskLaterAsynchronously(plugin, runnable, Math.max(0L, (millis + 49L) / 50L));
            } catch (Throwable t) {
                plugin.getLogger().warning("LMili 调度器未就绪且 Bukkit 桥接不可用，delayed 任务未提交: " + t);
            }
        });
        return CancellableTask.NONE;
    }

    /**
     * 异步周期任务（自重排递归链）。语义与固定速率一致：单轮耗时超过周期也不叠加并发，
     * 周期间隔最多一个全局 tick 的抖动。
     */
    public CancellableTask atFixedRateAsync(long delay, long period, TimeUnit unit, Runnable task) {
        long first = Math.max(0L, unit.toMillis(delay));
        long stepMillis = Math.max(1L, unit.toMillis(period));
        Handle handle = new Handle();
        if (mili() == null) {
            return park(() -> startAtFixedRateAsync(handle, first, stepMillis, task));
        }
        startAtFixedRateAsync(handle, first, stepMillis, task);
        return handle;
    }

    private void startAtFixedRateAsync(Handle handle, long first, long stepMillis, Runnable task) {
        final Runnable[] step = new Runnable[1];
        step[0] = () -> {
            if (!plugin.isEnabled()) return;
            try {
                task.run();
            } catch (Throwable t) {
                plugin.getLogger().warning("周期任务异常: " + t);
            }
            if (!plugin.isEnabled()) return;
            handle.set(asyncDelayed(stepMillis, TimeUnit.MILLISECONDS, step[0]));
        };
        handle.set(asyncDelayed(first, TimeUnit.MILLISECONDS, step[0]));
    }

    // -------------------------------------------------------------- sync

    /** 在全局 tick 线程执行；已在该线程则直接执行。 */
    public void sync(Runnable runnable) {
        if (Bukkit.isPrimaryThread()) {
            runnable.run();
            return;
        }
        try {
            Bukkit.getScheduler().runTask(plugin, runnable);
        } catch (Throwable t) {
            plugin.getLogger().warning("sync 任务提交失败: " + t);
        }
    }

    /**
     * 延迟后在全局 tick 线程执行。单跳提交，避免「异步到期再 sync 回跳」的两段式组合
     * 在调度器未就绪时被桥接内联成同栈无限递归。
     */
    public CancellableTask syncDelayed(long delay, TimeUnit unit, Runnable runnable) {
        long ticks = Math.max(0L, (Math.max(0L, unit.toMillis(delay)) + 49L) / 50L);
        try {
            BukkitTask task = Bukkit.getScheduler().runTaskLater(this.plugin, runnable, ticks);
            return new BukkitTaskHandle(task);
        } catch (Throwable t) {
            this.plugin.getLogger().warning("syncDelayed 任务提交失败: " + t);
            return CancellableTask.NONE;
        }
    }

    /**
     * 同步周期任务：任务体始终在全局 tick 线程执行，本轮结束后才排下一轮。
     * 适合需要读取在线玩家 / 背包等「位置无关但必须在 tick 线程」的逻辑。
     */
    public CancellableTask syncAtFixedRate(long delay, long period, TimeUnit unit, Runnable task) {
        long first = Math.max(0L, unit.toMillis(delay));
        long stepMillis = Math.max(1L, unit.toMillis(period));
        Handle handle = new Handle();
        if (mili() == null) {
            return park(() -> startSyncAtFixedRate(handle, first, stepMillis, task));
        }
        startSyncAtFixedRate(handle, first, stepMillis, task);
        return handle;
    }

    private void startSyncAtFixedRate(Handle handle, long first, long stepMillis, Runnable task) {
        final Runnable[] step = new Runnable[1];
        step[0] = () -> {
            if (!plugin.isEnabled()) return;
            try {
                task.run();
            } catch (Throwable t) {
                plugin.getLogger().warning("同步周期任务异常: " + t);
            }
            if (!plugin.isEnabled()) return;
            handle.set(syncDelayed(stepMillis, TimeUnit.MILLISECONDS, step[0]));
        };
        handle.set(syncDelayed(first, TimeUnit.MILLISECONDS, step[0]));
    }

    // ------------------------------------------------------------ region

    /** 在指定坐标所在区域线程执行；位置无效或调度器未就绪时退到全局 tick 线程。 */
    public void forLocation(Location location, Runnable runnable) {
        Scheduler scheduler = mili();
        if (location != null && location.getWorld() != null && scheduler != null) {
            scheduler.runAt(location, ctx -> runnable.run());
            return;
        }
        sync(runnable);
    }

    /**
     * 在实体所在区域线程执行。实体已消失（{@link EntityOrphanedException}）时安静退出，
     * 这与 Folia 之前 {@code retired} 回调的语义一致。
     */
    public void forEntity(Entity entity, EntityAction action) {
        Scheduler scheduler = mili();
        if (entity == null || scheduler == null) {
            sync(() -> runEntityAction(action, null));
            return;
        }
        scheduler.forEntity(entity).run(ctx -> runEntityAction(action, ctx));
    }

    private void runEntityAction(EntityAction action, EntityTaskContext ctx) {
        try {
            action.run(ctx);
        } catch (EntityOrphanedException ignored) {
            // 实体/玩家已下线：安静退出
        } catch (Throwable t) {
            plugin.getLogger().warning("实体任务异常: " + t);
        }
    }

    // ----------------------------------------------------------- checks

    public boolean isPrimaryThread() {
        return Bukkit.isPrimaryThread();
    }

    public void assertPrimary() {
        if (!isPrimaryThread()) {
            throw new IllegalStateException("非法的非全局 tick 线程 Bukkit 调用");
        }
    }

    public boolean isLmiliReady() {
        return mili() != null;
    }

    // --------------------------------------------------------- internal

    private Scheduler mili() {
        try {
            return Mili.isSupported() ? Mili.scheduler() : null;
        } catch (RuntimeException e) {
            return null;
        }
    }

    private void track(CancellableTask handle) {
        if (handle == null || handle == CancellableTask.NONE) return;
        tracked.add(handle);
        if (tracked.size() >= 64) {
            tracked.removeIf(CancellableTask::isDone);
        }
    }

    private void fallback(String kind, Runnable action) {
        // 仅在 LMili 调度器不可用时走到这里（启动早期）。Bukkit 桥接最终会把它排到
        // 全局 tick / worker，任务不会因为 no-op 调度器而丢失。
        action.run();
    }

    /**
     * 周期服务就绪门：未就绪时把启动闭包挂起（不提交到桥接，避免内联派发让自重排链同栈递归），
     * 由公共池等待器在 {@code Mili.isSupported()} 为真后统一恢复。
     */
    private CancellableTask park(Runnable starter) {
        ParkedService service = new ParkedService(starter);
        this.parked.add(service);
        if (this.degradedWarned.compareAndSet(false, true)) {
            plugin.getLogger().warning("LMili 调度器未就绪，" + this.parked.size()
                    + " 个周期服务已挂起，将在就绪后自动启动（未就绪时提交会被桥接内联派发）。");
        }
        if (this.gateRunning.compareAndSet(false, true)) {
            CompletableFuture.runAsync(this::gateAwait);
        }
        return service;
    }

    private void gateAwait() {
        long deadlineNanos = System.nanoTime() + GATE_TIMEOUT_MILLIS * 1_000_000L;
        while (!this.parked.isEmpty()) {
            if (mili() != null) {
                break;
            }
            if (System.nanoTime() >= deadlineNanos) {
                plugin.getLogger().severe("LMili 调度器未在超时内就绪，放弃 " + this.parked.size() + " 个已挂起的周期服务。");
                this.parked.clear();
                return;
            }
            try {
                Thread.sleep(GATE_POLL_MILLIS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
        if (!this.parked.isEmpty()) {
            Bukkit.getScheduler().runTask(plugin, this::flushParked);
        }
    }

    private void flushParked() {
        for (ParkedService service : this.parked) {
            service.start();
        }
        this.parked.clear();
    }

    /** 关闭时撤销尚未到期的任务。 */
    public void cancelAll() {
        for (ParkedService service : this.parked) {
            service.cancel();
        }
        this.parked.clear();
        for (CancellableTask handle : tracked) {
            try {
                handle.cancel();
            } catch (RuntimeException ignored) {
                // 句柄可能已终结
            }
        }
        tracked.clear();
    }

    /** 已挂起、等待就绪门恢复的周期服务。 */
    private static final class ParkedService implements CancellableTask {
        private final Runnable starter;
        private final AtomicBoolean cancelled = new AtomicBoolean(false);

        private ParkedService(Runnable starter) {
            this.starter = starter;
        }

        void start() {
            if (!this.cancelled.get()) {
                this.starter.run();
            }
        }

        @Override
        public boolean cancel() {
            return this.cancelled.compareAndSet(false, true);
        }

        @Override
        public boolean isCancelled() {
            return this.cancelled.get();
        }

        @Override
        public boolean isDone() {
            return false;
        }
    }

    /** 把遗留 {@link BukkitTask} 适配为 {@link CancellableTask}。 */
    private static final class BukkitTaskHandle implements CancellableTask {
        private final BukkitTask task;

        BukkitTaskHandle(BukkitTask task) {
            this.task = task;
        }

        @Override
        public boolean cancel() {
            if (this.task.isCancelled()) {
                return false;
            }
            this.task.cancel();
            return true;
        }

        @Override
        public boolean isCancelled() {
            return this.task.isCancelled();
        }

        @Override
        public boolean isDone() {
            // Bukkit API 无完成态查询，终态以已取消近似
            return this.task.isCancelled();
        }
    }

    /** 可链式取消的句柄：周期任务每次递归都会替换为下一个待执行任务的句柄。 */
    private static final class Handle implements CancellableTask {
        private final AtomicReference<CancellableTask> ref = new AtomicReference<>(CancellableTask.NONE);

        void set(CancellableTask handle) {
            if (handle != null) {
                ref.set(handle);
            }
        }

        @Override
        public boolean cancel() {
            return ref.get().cancel();
        }

        @Override
        public boolean isCancelled() {
            return ref.get().isCancelled();
        }

        @Override
        public boolean isDone() {
            return ref.get().isDone();
        }
    }
}

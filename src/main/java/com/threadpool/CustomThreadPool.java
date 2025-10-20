package com.threadpool;

import com.threadpool.config.ThreadPoolConfig;
import com.threadpool.queue.ArrayBlockingTaskQueue;
import com.threadpool.queue.TaskQueue;
import com.threadpool.reject.RejectPolicy;
import com.threadpool.worker.WorkerThread;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.TimeUnit;
import java.util.List;
import java.util.ArrayList;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * 自定义线程池实现
 * 完全手写的线程池，替代ThreadPoolExecutor
 * 
 * 核心特性：
 * 1. 支持核心线程数和最大线程数
 * 2. 支持任务队列和拒绝策略
 * 3. 支持动态扩容和线程回收
 * 4. 支持优雅关闭和强制关闭
 * 5. 提供完整的监控和统计信息
 * 
 * 学习要点：
 * 1. 线程池的核心设计原理
 * 2. AQS和锁机制的应用
 * 3. 线程生命周期管理
 * 4. 生产者-消费者模式
 * 5. 异常处理和资源管理
 * 
 * @author 龙豆豆
 * @since 20251020
 */
public class CustomThreadPool {
    
    /**
     * 线程池配置
     */
    private final ThreadPoolConfig config;
    
    /**
     * 任务队列
     */
    private final TaskQueue taskQueue;
    
    /**
     * 拒绝策略
     */
    private final RejectPolicy rejectPolicy;
    
    /**
     * 工作线程列表
     * 使用CopyOnWriteArrayList保证线程安全
     */
    private final List<WorkerThread> workers;
    
    /**
     * 当前线程数量
     * 使用AtomicInteger保证线程安全
     */
    private final AtomicInteger workerCount;
    
    /**
     * 线程池状态
     * 0: RUNNING, 1: SHUTDOWN, 2: STOP, 3: TERMINATED
     */
    private volatile int state;
    
    /**
     * 主锁 - 保护线程池状态和线程管理
     */
    private final ReentrantLock mainLock;
    
    /**
     * 终止条件 - 当线程池关闭时通知等待线程
     */
    private final Condition termination;
    
    /**
     * 统计信息
     */
    private final AtomicInteger completedTaskCount;
    private final AtomicInteger rejectedTaskCount;
    
    /**
     * 线程池状态常量
     */
    private static final int RUNNING = 0;
    private static final int SHUTDOWN = 1;
    private static final int STOP = 2;
    private static final int TERMINATED = 3;
    
    /**
     * 构造函数
     * 
     * @param config 线程池配置
     * @param rejectPolicy 拒绝策略
     */
    public CustomThreadPool(ThreadPoolConfig config, RejectPolicy rejectPolicy) {
        this.config = config;
        this.rejectPolicy = rejectPolicy;
        this.taskQueue = new ArrayBlockingTaskQueue(config.getQueueCapacity());
        this.workers = new CopyOnWriteArrayList<>();
        this.workerCount = new AtomicInteger(0);
        this.state = RUNNING;
        this.mainLock = new ReentrantLock();
        this.termination = mainLock.newCondition();
        this.completedTaskCount = new AtomicInteger(0);
        this.rejectedTaskCount = new AtomicInteger(0);
        
        // 预创建核心线程
        prestartCoreThreads();
    }
    
    /**
     * 预创建核心线程
     * 提高线程池的响应速度
     */
    private void prestartCoreThreads() {
        for (int i = 0; i < config.getCorePoolSize(); i++) {
            addWorker(null, true);
        }
    }
    
    /**
     * 提交任务到线程池
     * 
     * @param task 要执行的任务
     * @throws InterruptedException 
     * @throws RejectedExecutionException 如果任务被拒绝
     */
    public void execute(Runnable task) throws InterruptedException {
        if (task == null) {
            throw new NullPointerException("任务不能为null");
        }
        
        // 检查线程池状态
        if (!isRunning()) {
            reject(task);
            return;
        }
        
        // 如果当前运行的线程数还没达到 核心线程数：创建一个新的工作线程，新线程直接执行这个任务
        if (workerCount.get() < config.getCorePoolSize()) {
            if (addWorker(task, true)) {
                return;
            }
        }
        
        // 如果线程池还在运行，并且任务队列还能放下任务：
        if (isRunning() && taskQueue.offer(task)) {
            // 任务成功加入队列，检查是否需要创建新线程
            if (workerCount.get() == 0) {
                addWorker(null, false); // 创建非核心线程，新线程不执行这个任务，而是等待队列中的任务
            }
            return;
        }
        
        // 队列满了，尝试创建新线程
        if (!addWorker(task, false)) {
            // 无法创建新线程，执行拒绝策略
            reject(task);
        }
    }
    
    /**
     * 添加工作线程
     * 
     * @param firstTask 第一个任务，可能为null
     * @param core 是否为核心线程
     * @return true 如果成功创建线程，false 否则
     */
    private boolean addWorker(Runnable firstTask, boolean core) {
        // 检查是否可以创建新线程
        if (workerCount.get() >= (core ? config.getCorePoolSize() : config.getMaximumPoolSize())) {
            return false;
        }
        
        // 创建新的工作线程
        WorkerThread worker = new WorkerThread(
            config.getThreadNamePrefix() + "-" + workerCount.incrementAndGet(),
            taskQueue,
            this,
            config.getKeepAliveTime(),
            !core || config.isAllowCoreThreadTimeOut()
        );
        
        // 添加到工作线程列表
        workers.add(worker);
        
        // 启动线程
        worker.start();
        
        // 如果有第一个任务，立即执行
        if (firstTask != null) {
            // 这里需要特殊处理，因为任务已经在队列中
            // 实际实现中可能需要调整
        }
        
        return true;
    }
    
    /**
     * 拒绝任务
     * 
     * @param task 被拒绝的任务
     */
    private void reject(Runnable task) {
        rejectedTaskCount.incrementAndGet();
        try {
            rejectPolicy.reject(task, this);
        } catch (Exception e) {
            System.err.println("拒绝策略执行异常: " + e.getMessage());
            e.printStackTrace();
        }
    }
    
    /**
     * 优雅关闭线程池
     * 不再接受新任务，等待现有任务完成
     */
    public void shutdown() {
        mainLock.lock();
        try {
            if (state >= SHUTDOWN) {
                return; // 已经关闭
            }
            
            state = SHUTDOWN;
            System.out.println("线程池开始优雅关闭...");
            
            // 中断所有空闲线程
            for (WorkerThread worker : workers) {
                if (worker.isIdle()) {
                    worker.shutdown();
                }
            }
            
        } finally {
            mainLock.unlock();
        }
    }
    
    /**
     * 强制关闭线程池
     * 立即停止所有线程，不等待任务完成
     */
    public List<Runnable> shutdownNow() {
        mainLock.lock();
        try {
            if (state >= STOP) {
                return new ArrayList<>();
            }
            
            state = STOP;
            System.out.println("线程池开始强制关闭...");
            
            // 中断所有线程
            for (WorkerThread worker : workers) {
                worker.shutdownNow();
            }
            
            // 清空任务队列
            List<Runnable> remainingTasks = new ArrayList<>();
            Runnable task;
            while ((task = taskQueue.poll()) != null) {
                remainingTasks.add(task);
            }
            
            return remainingTasks;
            
        } finally {
            mainLock.unlock();
        }
    }
    
    /**
     * 等待线程池终止
     * 
     * @param timeout 超时时间
     * @param unit 时间单位
     * @return true 如果成功终止，false 如果超时
     */
    public boolean awaitTermination(long timeout, TimeUnit unit) throws InterruptedException {
        long nanos = unit.toNanos(timeout);
        mainLock.lock();
        try {
            while (state < TERMINATED) {
                if (nanos <= 0) {
                    return false;
                }
                nanos = termination.awaitNanos(nanos);
            }
            return true;
        } finally {
            mainLock.unlock();
        }
    }
    
    /**
     * 检查线程池是否正在运行
     * 
     * @return true 如果正在运行，false 否则
     */
    public boolean isRunning() {
        return state == RUNNING;
    }
    
    /**
     * 检查线程池是否已关闭
     * 
     * @return true 如果已关闭，false 否则
     */
    public boolean isShutdown() {
        return state >= SHUTDOWN;
    }
    
    /**
     * 检查线程池是否已终止
     * 
     * @return true 如果已终止，false 否则
     */
    public boolean isTerminated() {
        return state == TERMINATED;
    }
    
    /**
     * 获取线程池状态信息
     * 
     * @return 状态信息字符串
     */
    public String getStatus() {
        return "CustomThreadPool{" +
                "state=" + getStateString() +
                ", workerCount=" + workerCount.get() +
                ", queueSize=" + taskQueue.size() +
                ", completedTasks=" + completedTaskCount.get() +
                ", rejectedTasks=" + rejectedTaskCount.get() +
                '}';
    }
    
    /**
     * 获取状态字符串
     * 
     * @return 状态字符串
     */
    private String getStateString() {
        switch (state) {
            case RUNNING: return "RUNNING";
            case SHUTDOWN: return "SHUTDOWN";
            case STOP: return "STOP";
            case TERMINATED: return "TERMINATED";
            default: return "UNKNOWN";
        }
    }
    
    /**
     * 获取工作线程数量
     * 
     * @return 工作线程数量
     */
    public int getWorkerCount() {
        return workerCount.get();
    }
    
    /**
     * 获取队列大小
     * 
     * @return 队列中的任务数量
     */
    public int getQueueSize() {
        return taskQueue.size();
    }
    
    /**
     * 获取已完成任务数量
     * 
     * @return 已完成任务数量
     */
    public int getCompletedTaskCount() {
        return completedTaskCount.get();
    }
    
    /**
     * 获取被拒绝任务数量
     * 
     * @return 被拒绝任务数量
     */
    public int getRejectedTaskCount() {
        return rejectedTaskCount.get();
    }
    
    /**
     * 获取线程池配置
     * 
     * @return 线程池配置
     */
    public ThreadPoolConfig getConfig() {
        return config;
    }
    
    @Override
    public String toString() {
        return getStatus();
    }
}


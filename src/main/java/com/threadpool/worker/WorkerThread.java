package com.threadpool.worker;

import com.threadpool.queue.TaskQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 工作线程类
 * 线程池中的工作线程，负责从队列中取出任务并执行
 * 
 * 核心功能：
 * 1. 从任务队列中获取任务
 * 2. 执行任务
 * 3. 处理线程生命周期管理
 * 4. 支持线程中断和优雅关闭
 * 
 * 学习要点：
 * 1. 线程的生命周期管理
 * 2. 中断机制的使用
 * 3. 原子操作的应用
 * 4. 异常处理策略
 * 
 * @author 带练导师
 * @since 2024
 */
public class WorkerThread extends Thread {
    
    /**
     * 任务队列 - 工作线程从中获取任务
     */
    private final TaskQueue taskQueue;
    
    /**
     * 线程池引用 - 用于获取配置和状态信息
     */
    private final Object threadPool;
    
    /**
     * 线程是否正在运行
     * 使用AtomicBoolean保证线程安全
     */
    private final AtomicBoolean running;
    
    /**
     * 线程是否被中断
     * 用于优雅关闭线程
     */
    private final AtomicBoolean interrupted;
    
    /**
     * 线程空闲时间（毫秒）
     * 用于判断线程是否应该被回收
     */
    private final long keepAliveTime;
    
    /**
     * 线程是否允许超时
     * true: 线程在空闲时会被回收
     * false: 线程永远不会被回收（核心线程）
     */
    private final boolean allowTimeout;
    
    /**
     * 线程执行的任务数量统计
     * 用于监控和调试
     */
    private final AtomicLong completedTasks;
    
    /**
     * 线程最后活跃时间
     * 用于判断线程是否空闲超时
     */
    private volatile long lastActiveTime;
    
    /**
     * 当前正在执行的任务
     * 用于监控和调试
     */
    private volatile Runnable currentTask;
    
    /**
     * 构造函数
     * 
     * @param name 线程名称
     * @param taskQueue 任务队列
     * @param threadPool 线程池引用
     * @param keepAliveTime 线程空闲时间
     * @param allowTimeout 是否允许超时
     */
    public WorkerThread(String name, TaskQueue taskQueue, Object threadPool, 
                       long keepAliveTime, boolean allowTimeout) {
        super(name);
        this.taskQueue = taskQueue;
        this.threadPool = threadPool;
        this.keepAliveTime = keepAliveTime;
        this.allowTimeout = allowTimeout;
        this.running = new AtomicBoolean(false);
        this.interrupted = new AtomicBoolean(false);
        this.completedTasks = new AtomicLong(0);
        this.lastActiveTime = System.currentTimeMillis();
        
        // 设置为守护线程，避免阻止JVM退出
        setDaemon(false);
    }
    
    @Override
    public void run() {
        running.set(true);
        lastActiveTime = System.currentTimeMillis();
        
        System.out.println("工作线程启动: " + getName());
        
        try {
            // 主循环 - 不断从队列中获取任务并执行
            while (running.get() && !interrupted.get()) {
                try {
                    // 从队列中获取任务
                    Runnable task = getTask();
                    
                    if (task != null) {
                        // 执行任务
                        executeTask(task);
                    } else {
                        // 没有任务，检查是否应该退出
                        if (shouldExit()) {
                            break;
                        }
                    }
                    
                } catch (InterruptedException e) {
                    // 线程被中断，退出循环
                    System.out.println("工作线程被中断: " + getName());
                    break;
                } catch (Exception e) {
                    // 处理其他异常，避免线程意外退出
                    System.err.println("工作线程执行异常: " + getName() + ", " + e.getMessage());
                    e.printStackTrace();
                }
            }
            
        } finally {
            // 清理资源
            cleanup();
        }
        
        System.out.println("工作线程退出: " + getName() + ", 完成任务数: " + completedTasks.get());
    }
    
    /**
     * 从队列中获取任务
     * 
     * @return 任务，如果没有任务返回null
     * @throws InterruptedException 如果等待过程中被中断
     */
    private Runnable getTask() throws InterruptedException {
        // 如果允许超时，使用超时等待
        if (allowTimeout && keepAliveTime > 0) {
            return taskQueue.poll(keepAliveTime);
        } else {
            // 核心线程，无限等待
            return taskQueue.poll(Long.MAX_VALUE);
        }
    }
    
    /**
     * 执行任务
     * 
     * @param task 要执行的任务
     */
    private void executeTask(Runnable task) {
        currentTask = task;
        lastActiveTime = System.currentTimeMillis();
        
        try {
            System.out.println("工作线程 " + getName() + " 开始执行任务: " + task.toString());
            
            // 执行任务
            task.run();
            
            // 更新统计信息
            completedTasks.incrementAndGet();
            
            System.out.println("工作线程 " + getName() + " 完成任务: " + task.toString());
            
        } catch (Exception e) {
            // 任务执行异常，记录日志但不影响线程
            System.err.println("任务执行异常: " + task.toString() + ", " + e.getMessage());
            e.printStackTrace();
        } finally {
            currentTask = null;
        }
    }
    
    /**
     * 判断线程是否应该退出
     * 
     * @return true 如果应该退出，false 否则
     */
    private boolean shouldExit() {
        // 如果允许超时且空闲时间超过阈值，则退出
        if (allowTimeout && keepAliveTime > 0) {
            long idleTime = System.currentTimeMillis() - lastActiveTime;
            return idleTime >= keepAliveTime;
        }
        
        // 核心线程不应该退出
        return false;
    }
    
    /**
     * 清理资源
     */
    private void cleanup() {
        running.set(false);
        currentTask = null;
    }
    
    /**
     * 优雅关闭线程
     * 设置中断标志，等待线程自然退出
     */
    public void shutdown() {
        System.out.println("开始关闭工作线程: " + getName());
        interrupted.set(true);
        interrupt(); // 中断等待状态
    }
    
    /**
     * 强制关闭线程
     * 立即中断线程，不等待任务完成
     */
    public void shutdownNow() {
        System.out.println("强制关闭工作线程: " + getName());
        interrupted.set(true);
        running.set(false);
        interrupt();
    }
    
    /**
     * 检查线程是否正在运行
     * 
     * @return true 如果正在运行，false 否则
     */
    public boolean isRunning() {
        return running.get();
    }
    
    /**
     * 检查线程是否被中断
     * 
     * @return true 如果被中断，false 否则
     */
    public boolean isInterrupted() {
        return interrupted.get();
    }
    
    /**
     * 获取线程执行的任务数量
     * 
     * @return 完成的任务数量
     */
    public long getCompletedTasks() {
        return completedTasks.get();
    }
    
    /**
     * 获取线程空闲时间
     * 
     * @return 空闲时间（毫秒）
     */
    public long getIdleTime() {
        return System.currentTimeMillis() - lastActiveTime;
    }
    
    /**
     * 获取当前正在执行的任务
     * 
     * @return 当前任务，如果没有返回null
     */
    public Runnable getCurrentTask() {
        return currentTask;
    }
    
    /**
     * 检查线程是否空闲
     * 
     * @return true 如果空闲，false 否则
     */
    public boolean isIdle() {
        return currentTask == null;
    }
    
    @Override
    public String toString() {
        return "WorkerThread{" +
                "name='" + getName() + '\'' +
                ", running=" + running.get() +
                ", interrupted=" + interrupted.get() +
                ", completedTasks=" + completedTasks.get() +
                ", idleTime=" + getIdleTime() +
                ", currentTask=" + (currentTask != null ? currentTask.toString() : "null") +
                '}';
    }
}


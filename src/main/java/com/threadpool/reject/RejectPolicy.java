package com.threadpool.reject;

import java.util.concurrent.RejectedExecutionException;

/**
 * 拒绝策略接口
 * 当线程池和队列都满了，新任务无法处理时的策略
 * 
 * 设计模式：策略模式 - 将不同的拒绝处理逻辑封装成不同的策略
 * 
 * @author 龙豆豆
 * @since 20251017
 */
@FunctionalInterface  // 函数式接口，只有一个抽象方法
public interface RejectPolicy {
    
    /**
     * 拒绝执行任务
     * 
     * @param task 被拒绝的任务
     * @param executor 执行器（线程池）的引用，用于获取线程池状态信息
     * @throws RejectedExecutionException 当策略决定抛出异常时
     */
    void reject(Runnable task, Object executor) throws RejectedExecutionException;
}

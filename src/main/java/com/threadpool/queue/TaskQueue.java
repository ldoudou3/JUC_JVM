package com.threadpool.queue;

/**
 * 任务队列接口
 * 定义线程池中任务队列的基本操作
 * 
 * 设计模式：适配器模式 - 适配不同的队列实现
 * 核心思想：生产者-消费者模式
 * 
 * 学习要点：
 * 1. 阻塞队列的基本操作
 * 2. 线程安全的数据结构设计
 * 3. 生产者-消费者模式的应用
 * 
 * @author 龙豆豆
 * @since 20251017
 */
public interface TaskQueue {
    
    /**
     * 添加任务到队列（非阻塞）
     * 
     * @param task 要添加的任务
     * @return true 如果任务成功添加，false 如果队列已满
     * @throws InterruptedException 如果等待过程中被中断
     */
    boolean offer(Runnable task) throws InterruptedException;

    
    /**
     * 添加任务到队列（阻塞）
     * 如果队列满了，会阻塞直到有空间或超时
     * 
     * @param task 要添加的任务
     * @param timeout 超时时间（毫秒）
     * @return true 如果任务成功添加，false 如果超时
     * @throws InterruptedException 如果等待过程中被中断
     */
    boolean offer(Runnable task, long timeout) throws InterruptedException;
    
    /**
     * 从队列中取出任务（阻塞）
     * 如果队列为空，会阻塞直到有任务或超时
     * 
     * @param timeout 超时时间（毫秒）
     * @return 取出的任务，如果超时返回null
     * @throws InterruptedException 如果等待过程中被中断
     */
    Runnable poll(long timeout) throws InterruptedException;
    
    /**
     * 从队列中取出任务（非阻塞）
     * 
     * @return 取出的任务，如果队列为空返回null
     */
    Runnable poll();
    
    /**
     * 获取队列中当前的任务数量
     * 
     * @return 队列中的任务数量
     */
    int size();
    
    /**
     * 检查队列是否为空
     * 
     * @return true 如果队列为空，false 否则
     */
    boolean isEmpty();
    
    /**
     * 检查队列是否已满
     * 
     * @return true 如果队列已满，false 否则
     */
    boolean isFull();
    
    /**
     * 获取队列的容量
     * 
     * @return 队列的最大容量
     */
    int capacity();
    
    /**
     * 清空队列
     * 移除队列中的所有任务
     */
    void clear();
    
    /**
     * 获取队列的剩余容量
     * 
     * @return 队列还能容纳的任务数量
     */
    default int remainingCapacity() {
        return capacity() - size();
    }
}

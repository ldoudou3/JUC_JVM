package com.threadpool.queue;

import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * 基于数组的阻塞任务队列实现
 * 使用ReentrantLock + Condition实现线程安全的阻塞操作
 * 
 * 核心特性：
 * 1. 固定容量，避免内存溢出
 * 2. FIFO（先进先出）顺序
 * 3. 线程安全的阻塞操作
 * 4. 支持超时机制
 * 
 * 学习要点：
 * 1. ReentrantLock的使用
 * 2. Condition的await/signal机制
 * 3. 生产者-消费者模式的实现
 * 4. 环形数组的设计
 * 
 * @author 龙豆豆
 * @since 20251020
 */
public class ArrayBlockingTaskQueue implements TaskQueue {
    
    /**
     * 存储任务的数组
     * 使用环形数组实现，提高空间利用率
     */
    private final Runnable[] tasks;
    
    /**
     * 队列容量
     */
    private final int capacity;
    
    /**
     * 队列头指针 - 下一个要取出的位置
     */
    private int head;
    
    /**
     * 队列尾指针 - 下一个要插入的位置
     */
    private int tail;
    
    /**
     * 当前队列中的任务数量
     */
    private int count;
    
    /**
     * 主锁 - 保护队列的所有操作
     * 使用ReentrantLock而不是synchronized，提供更灵活的锁控制
     */
    private final ReentrantLock lock;
    
    /**
     * 非空条件 - 当队列有任务时通知消费者
     */
    private final Condition notEmpty;
    
    /**
     * 非满条件 - 当队列有空间时通知生产者
     */
    private final Condition notFull;
    
    /**
     * 构造函数
     * 
     * @param capacity 队列容量，必须大于0
     * @throws IllegalArgumentException 如果容量小于等于0
     */
    public ArrayBlockingTaskQueue(int capacity) {
        if (capacity <= 0) {
            throw new IllegalArgumentException("队列容量必须大于0");
        }
        
        this.capacity = capacity;
        this.tasks = new Runnable[capacity];
        this.head = 0;
        this.tail = 0;
        this.count = 0;
        
        // 初始化锁和条件变量
        this.lock = new ReentrantLock();
        this.notEmpty = lock.newCondition();
        this.notFull = lock.newCondition();
    }
    
    @Override
    public boolean offer(Runnable task) throws InterruptedException {
        if (task == null) {
            throw new NullPointerException("任务不能为null");
        }
        
        lock.lock();
        try {
            // 如果队列满了，等待直到有空间
            while (count == capacity) {
                notFull.await();
            }
            
            // 添加任务到队列尾部
            tasks[tail] = task;
            tail = (tail + 1) % capacity;
            count++;
            
            // 通知等待的消费者
            notEmpty.signal();
            return true;
            
        } finally {
            lock.unlock();
        }
    }
    
    @Override
    public boolean offer(Runnable task, long timeout) throws InterruptedException {
        if (task == null) {
            throw new NullPointerException("任务不能为null");
        }
        
        long nanos = timeout * 1_000_000; // 转换为纳秒
        lock.lock();
        try {
            // 如果队列满了，等待直到有空间或超时
            while (count == capacity) {
                if (nanos <= 0) {
                    return false; // 超时
                }
                nanos = notFull.awaitNanos(nanos);
            }
            
            // 添加任务到队列尾部
            tasks[tail] = task;
            tail = (tail + 1) % capacity;
            count++;
            
            // 通知等待的消费者
            notEmpty.signal();
            return true;
            
        } finally {
            lock.unlock();
        }
    }
    
    @Override
    public Runnable poll(long timeout) throws InterruptedException {
        long nanos = timeout * 1_000_000; // 转换为纳秒
        lock.lock();
        try {
            // 如果队列为空，等待直到有任务或超时
            while (count == 0) {
                if (nanos <= 0) {
                    return null; // 超时
                }
                nanos = notEmpty.awaitNanos(nanos);
            }
            
            // 从队列头部取出任务
            Runnable task = tasks[head];
            tasks[head] = null; // 帮助GC
            head = (head + 1) % capacity;
            count--;
            
            // 通知等待的生产者
            notFull.signal();
            return task;
            
        } finally {
            lock.unlock();
        }
    }
    
    @Override
    public Runnable poll() {
        lock.lock();
        try {
            if (count == 0) {
                return null;
            }
            
            // 从队列头部取出任务
            Runnable task = tasks[head];
            tasks[head] = null; // 帮助GC
            head = (head + 1) % capacity;
            count--;
            
            // 通知等待的生产者
            notFull.signal();
            return task;
            
        } finally {
            lock.unlock();
        }
    }
    
    @Override
    public int size() {
        lock.lock();
        try {
            return count;
        } finally {
            lock.unlock();
        }
    }
    
    @Override
    public boolean isEmpty() {
        lock.lock();
        try {
            return count == 0;
        } finally {
            lock.unlock();
        }
    }
    
    @Override
    public boolean isFull() {
        lock.lock();
        try {
            return count == capacity;
        } finally {
            lock.unlock();
        }
    }
    
    @Override
    public int capacity() {
        return capacity;
    }
    
    @Override
    public void clear() {
        lock.lock();
        try {
            // 清空所有任务
            for (int i = 0; i < capacity; i++) {
                tasks[i] = null;
            }
            head = 0;
            tail = 0;
            count = 0;
            
            // 通知所有等待的线程
            notFull.signalAll();
        } finally {
            lock.unlock();
        }
    }
    
    @Override
    public String toString() {
        lock.lock();
        try {
            return "ArrayBlockingTaskQueue{" +
                    "capacity=" + capacity +
                    ", size=" + count +
                    ", head=" + head +
                    ", tail=" + tail +
                    '}';
        } finally {
            lock.unlock();
        }
    }
}

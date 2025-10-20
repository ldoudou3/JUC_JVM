package com.threadpool.test;

import com.threadpool.CustomThreadPool;
import com.threadpool.config.ThreadPoolConfig;
import com.threadpool.reject.RejectPolicies;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 线程池测试类
 * 验证自定义线程池的各种功能
 * 
 * 测试场景：
 * 1. 基本任务执行
 * 2. 并发任务执行
 * 3. 队列满时的拒绝策略
 * 4. 线程池关闭
 * 5. 性能测试
 * 
 * @author 带练导师
 * @since 2024
 */
public class ThreadPoolTest {
    
    public static void main(String[] args) {
        System.out.println("=== 自定义线程池测试开始 ===\n");
        
        // 测试1: 基本功能测试
        testBasicFunctionality();
        
        // 测试2: 并发测试
        testConcurrency();
        
        // 测试3: 拒绝策略测试
        testRejectPolicy();
        
        // 测试4: 线程池关闭测试
        testShutdown();
        
        // 测试5: 性能测试
        testPerformance();
        
        System.out.println("\n=== 自定义线程池测试完成 ===");
    }
    
    /**
     * 测试1: 基本功能测试
     * 验证线程池能正常执行任务
     */
    private static void testBasicFunctionality() {
        System.out.println("--- 测试1: 基本功能测试 ---");
        
        // 创建线程池配置
        ThreadPoolConfig config = ThreadPoolConfig.builder()
                .corePoolSize(2)
                .maximumPoolSize(4)
                .queueCapacity(10)
                .threadNamePrefix("basic-test")
                .build();
        
        // 创建线程池
        CustomThreadPool threadPool = new CustomThreadPool(config, RejectPolicies.abort());
        
        try {
            // 提交简单任务
            for (int i = 0; i < 5; i++) {
                final int taskId = i;
                threadPool.execute(() -> {
                    System.out.println("执行任务 " + taskId + " 在线程 " + Thread.currentThread().getName());
                    try {
                        Thread.sleep(1000); // 模拟任务执行
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                });
            }
            
            // 等待任务完成
            Thread.sleep(6000);
            
            System.out.println("基本功能测试完成，线程池状态: " + threadPool.getStatus());
            
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            threadPool.shutdown();
        }
        
        System.out.println();
    }
    
    /**
     * 测试2: 并发测试
     * 验证线程池在高并发下的表现
     */
    private static void testConcurrency() {
        System.out.println("--- 测试2: 并发测试 ---");
        
        ThreadPoolConfig config = ThreadPoolConfig.builder()
                .corePoolSize(3)
                .maximumPoolSize(6)
                .queueCapacity(20)
                .threadNamePrefix("concurrency-test")
                .build();
        
        CustomThreadPool threadPool = new CustomThreadPool(config, RejectPolicies.abort());
        
        try {
            int taskCount = 50;
            CountDownLatch latch = new CountDownLatch(taskCount);
            AtomicInteger completedTasks = new AtomicInteger(0);
            
            long startTime = System.currentTimeMillis();
            
            // 提交大量并发任务
            for (int i = 0; i < taskCount; i++) {
                final int taskId = i;
                threadPool.execute(() -> {
                    try {
                        // 模拟任务执行
                        Thread.sleep(100 + (int)(Math.random() * 200));
                        completedTasks.incrementAndGet();
                        System.out.println("完成任务 " + taskId + " 在线程 " + Thread.currentThread().getName());
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    } finally {
                        latch.countDown();
                    }
                });
            }
            
            // 等待所有任务完成
            latch.await();
            
            long endTime = System.currentTimeMillis();
            
            System.out.println("并发测试完成:");
            System.out.println("  总任务数: " + taskCount);
            System.out.println("  完成任务数: " + completedTasks.get());
            System.out.println("  执行时间: " + (endTime - startTime) + "ms");
            System.out.println("  线程池状态: " + threadPool.getStatus());
            
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            threadPool.shutdown();
        }
        
        System.out.println();
    }
    
    /**
     * 测试3: 拒绝策略测试
     * 验证当队列满时的拒绝策略
     */
    private static void testRejectPolicy() {
        System.out.println("--- 测试3: 拒绝策略测试 ---");
        
        ThreadPoolConfig config = ThreadPoolConfig.builder()
                .corePoolSize(1)
                .maximumPoolSize(2)
                .queueCapacity(3)
                .threadNamePrefix("reject-test")
                .build();
        
        CustomThreadPool threadPool = new CustomThreadPool(config, RejectPolicies.callerRuns());
        
        try {
            // 提交超过容量的任务
            for (int i = 0; i < 10; i++) {
                final int taskId = i;
                threadPool.execute(() -> {
                    System.out.println("执行任务 " + taskId + " 在线程 " + Thread.currentThread().getName());
                    try {
                        Thread.sleep(2000); // 长时间任务，占满线程池
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                });
            }
            
            // 等待一段时间观察拒绝策略
            Thread.sleep(3000);
            
            System.out.println("拒绝策略测试完成，线程池状态: " + threadPool.getStatus());
            
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            threadPool.shutdown();
        }
        
        System.out.println();
    }
    
    /**
     * 测试4: 线程池关闭测试
     * 验证优雅关闭和强制关闭
     */
    private static void testShutdown() {
        System.out.println("--- 测试4: 线程池关闭测试 ---");
        
        ThreadPoolConfig config = ThreadPoolConfig.builder()
                .corePoolSize(2)
                .maximumPoolSize(4)
                .queueCapacity(10)
                .threadNamePrefix("shutdown-test")
                .build();
        
        CustomThreadPool threadPool = new CustomThreadPool(config, RejectPolicies.abort());
        
        try {
            // 提交一些长时间任务
            for (int i = 0; i < 5; i++) {
                final int taskId = i;
                threadPool.execute(() -> {
                    System.out.println("开始执行任务 " + taskId + " 在线程 " + Thread.currentThread().getName());
                    try {
                        Thread.sleep(3000); // 长时间任务
                        System.out.println("完成任务 " + taskId);
                    } catch (InterruptedException e) {
                        System.out.println("任务 " + taskId + " 被中断");
                        Thread.currentThread().interrupt();
                    }
                });
            }
            
            // 等待一段时间
            Thread.sleep(1000);
            
            // 优雅关闭
            System.out.println("开始优雅关闭线程池...");
            threadPool.shutdown();
            
            // 等待关闭完成
            boolean terminated = threadPool.awaitTermination(5, TimeUnit.SECONDS);
            if (terminated) {
                System.out.println("线程池优雅关闭成功");
            } else {
                System.out.println("线程池优雅关闭超时，强制关闭");
                threadPool.shutdownNow();
            }
            
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        
        System.out.println();
    }
    
    /**
     * 测试5: 性能测试
     * 对比自定义线程池和标准线程池的性能
     */
    private static void testPerformance() {
        System.out.println("--- 测试5: 性能测试 ---");
        
        ThreadPoolConfig config = ThreadPoolConfig.builder()
                .corePoolSize(4)
                .maximumPoolSize(8)
                .queueCapacity(100)
                .threadNamePrefix("performance-test")
                .build();
        
        CustomThreadPool customThreadPool = new CustomThreadPool(config, RejectPolicies.abort());
        
        try {
            int taskCount = 1000;
            CountDownLatch latch = new CountDownLatch(taskCount);
            AtomicInteger completedTasks = new AtomicInteger(0);
            
            long startTime = System.currentTimeMillis();
            
            // 提交大量任务
            for (int i = 0; i < taskCount; i++) {
                final int taskId = i;
                customThreadPool.execute(() -> {
                    // 模拟CPU密集型任务
                    int result = 0;
                    for (int j = 0; j < 1000; j++) {
                        result += j * j;
                    }
                    completedTasks.incrementAndGet();
                    latch.countDown();
                });
            }
            
            // 等待所有任务完成
            latch.await();
            
            long endTime = System.currentTimeMillis();
            
            System.out.println("性能测试结果:");
            System.out.println("  总任务数: " + taskCount);
            System.out.println("  完成任务数: " + completedTasks.get());
            System.out.println("  执行时间: " + (endTime - startTime) + "ms");
            System.out.println("  平均每任务时间: " + (endTime - startTime) / (double)taskCount + "ms");
            System.out.println("  线程池状态: " + customThreadPool.getStatus());
            
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            customThreadPool.shutdown();
        }
        
        System.out.println();
    }
}


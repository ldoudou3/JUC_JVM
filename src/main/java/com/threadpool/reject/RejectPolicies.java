package com.threadpool.reject;

import java.util.concurrent.RejectedExecutionException;

/**
 * 拒绝策略实现类
 * 提供多种常用的拒绝策略，采用工厂模式
 * 
 * 学习要点：
 * 1. 策略模式的应用
 * 2. 函数式接口的使用
 * 3. 不同拒绝策略的业务场景
 * 
 * @author 龙豆豆
 * @since 20251017
 */
public class RejectPolicies {
    
    /**
     * 1. 丢弃策略 - 直接丢弃新任务，不抛异常
     * 
     * 适用场景：
     * - 对任务丢失不敏感的场景
     * - 高并发下保护系统稳定性
     * - 日志记录、监控数据等可丢失的任务
     * 
     * 优点：不会影响系统稳定性
     * 缺点：任务可能丢失，需要业务层处理
     */
    public static RejectPolicy discard() {
        return (task, executor) -> {
            // 静默丢弃，可以记录日志
            System.out.println("任务被丢弃: " + task.toString());
        };
    }
    
    /**
     * 2. 抛异常策略 - 抛出RejectedExecutionException异常
     * 
     * 适用场景：
     * - 需要业务层感知任务被拒绝
     * - 对任务执行有严格要求
     * - 需要重试机制的场景
     * 
     * 优点：业务层可以感知并处理
     * 缺点：可能影响调用线程
     */
    public static RejectPolicy abort() {
        return (task, executor) -> {
            throw new RejectedExecutionException("任务被拒绝执行: " + task.toString());
        };
    }
    
    /**
     * 3. 调用者执行策略 - 由提交任务的线程执行
     * 
     * 适用场景：
     * - 任务执行时间较短
     * - 调用线程可以承担额外工作
     * - 需要保证任务一定被执行
     * 
     * 优点：任务不会丢失
     * 缺点：可能阻塞调用线程，影响响应性
     */
    public static RejectPolicy callerRuns() {
        return (task, executor) -> {
            System.out.println("调用者执行任务: " + task.toString());
            try {
                task.run(); // 这就是在执行任务了啊，原来线程执行任务，在编程的时候就是这个函数运行就行？
            } catch (Exception e) {
                System.err.println("调用者执行任务时发生异常: " + e.getMessage());
                e.printStackTrace();
            }
        };
    }
    
    /**
     * 4. 丢弃最老任务策略 - 丢弃队列中最老的任务，然后提交新任务
     * 
     * 适用场景：
     * - 任务有时效性，老任务可能已经过期
     * - 需要保证新任务有执行机会
     * - 对任务顺序不敏感的场景
     * 
     * 优点：新任务有机会执行
     * 缺点：可能丢失重要任务
     */
    public static RejectPolicy discardOldest() {
        return (task, executor) -> {
            // 这里需要访问队列，实际实现中会通过executor参数获取
            System.out.println("丢弃最老任务，提交新任务: " + task.toString());
            // 注意：这个策略需要线程池配合，在队列操作时实现
            throw new RejectedExecutionException("丢弃最老任务策略需要线程池配合实现");
        };
    }
    
    /**
     * 5. 自定义策略 - 允许用户自定义拒绝处理逻辑
     * 
     * 适用场景：
     * - 有特殊的业务需求
     * - 需要记录详细的任务信息
     * - 需要调用外部服务处理拒绝任务
     * 
     * @param customHandler 自定义处理逻辑
     * @return 自定义拒绝策略
     */
    public static RejectPolicy custom(RejectPolicy customHandler) {
        return customHandler;
    }
    
    /**
     * 6. 带重试的拒绝策略 - 尝试重新提交任务
     * 
     * 适用场景：
     * - 任务执行失败需要重试
     * - 临时性资源不足
     * - 需要降级处理的场景
     * 
     * @param maxRetries 最大重试次数
     * @param retryDelay 重试间隔（毫秒）
     * @return 带重试的拒绝策略
     */
    public static RejectPolicy retry(int maxRetries, long retryDelay) {
        return (task, executor) -> {
            System.out.println("任务被拒绝，尝试重试: " + task.toString());
            
            for (int i = 0; i < maxRetries; i++) {
                try {
                    Thread.sleep(retryDelay);
                    // 这里需要重新提交任务，实际实现中需要线程池支持
                    System.out.println("第" + (i + 1) + "次重试提交任务");
                    // 注意：这个策略需要线程池配合，提供重新提交的接口
                    return; // 假设重试成功
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new RejectedExecutionException("重试过程中被中断", e);
                }
            }
            
            // 重试失败，抛出异常
            throw new RejectedExecutionException("任务重试" + maxRetries + "次后仍然失败");
        };
    }
    
    /**
     * 7. 降级策略 - 执行简化版本的任务
     * 
     * 适用场景：
     * - 有备用的简化处理逻辑
     * - 需要保证基本功能可用
     * - 高并发下的降级处理
     * 
     * @param fallbackTask 降级任务
     * @return 降级拒绝策略
     */
    public static RejectPolicy fallback(Runnable fallbackTask) {
        return (task, executor) -> {
            System.out.println("执行降级任务: " + fallbackTask.toString());
            try {
                fallbackTask.run();
            } catch (Exception e) {
                System.err.println("降级任务执行失败: " + e.getMessage());
                e.printStackTrace();
            }
        };
    }
}

package com.threadpool.config;

/**
 * 线程池配置类
 * 定义线程池的核心参数，采用建造者模式便于配置
 * 
 * 有新的任务进来时，如果核心线程有空闲，则核心线程来执行新任务。
 * 如果核心线程不空闲，则将任务加入到任务队列中。
 * 任务队列满了，则创建非核心线程来执行任务。
 * 非核心线程达到最大线程数，则执行拒绝策略。
 * 
 * @author 龙豆豆
 * @since 20251017
 */
public class ThreadPoolConfig {
    
    /**
     * 核心线程数 - 线程池中始终保持活跃的线程数量
     * 即使空闲也不会被销毁，类比公司的正式员工
     */
    private final int corePoolSize;
    
    /**
     * 最大线程数 - 线程池允许创建的最大线程数量
     * 当队列满了且核心线程都在忙时，会创建新线程直到达到最大值
     */
    private final int maximumPoolSize;
    
    /**
     * 线程空闲时间 - 非核心线程在空闲多长时间后被销毁
     * 单位：毫秒，核心线程不受此限制
     */
    private final long keepAliveTime;
    
    /**
     * 任务队列容量 - 队列能存储的最大任务数量
     * 当队列满了且线程数未达到最大值时，会创建新线程
     */
    private final int queueCapacity;
    
    /**
     * 线程名前缀 - 便于调试和监控
     * 例如：custom-thread-pool-1, custom-thread-pool-2
     */
    private final String threadNamePrefix;
    
    /**
     * 是否允许核心线程超时
     * true: 核心线程也会在空闲时被销毁
     * false: 核心线程永远不会被销毁（默认行为）
     */
    private final boolean allowCoreThreadTimeOut;
    
    /**
     * 私有构造函数，只能通过Builder创建实例
     * 确保配置的不可变性和线程安全
     */
    private ThreadPoolConfig(Builder builder) {
        this.corePoolSize = builder.corePoolSize;
        this.maximumPoolSize = builder.maximumPoolSize;
        this.keepAliveTime = builder.keepAliveTime;
        this.queueCapacity = builder.queueCapacity;
        this.threadNamePrefix = builder.threadNamePrefix;
        this.allowCoreThreadTimeOut = builder.allowCoreThreadTimeOut;
        
        // 参数校验
        validateConfig();
    }
    
    /**
     * 配置参数校验
     * 确保配置的合理性和线程池能正常工作
     */
    private void validateConfig() {
        if (corePoolSize < 0) {
            throw new IllegalArgumentException("核心线程数不能小于0");
        }
        if (maximumPoolSize <= 0) {
            throw new IllegalArgumentException("最大线程数必须大于0");
        }
        if (corePoolSize > maximumPoolSize) {
            throw new IllegalArgumentException("核心线程数不能大于最大线程数");
        }
        if (keepAliveTime < 0) {
            throw new IllegalArgumentException("线程空闲时间不能小于0");
        }
        if (queueCapacity <= 0) {
            throw new IllegalArgumentException("队列容量必须大于0");
        }
        if (threadNamePrefix == null || threadNamePrefix.trim().isEmpty()) {
            throw new IllegalArgumentException("线程名前缀不能为空");
        }
    }
    
    // Getter方法 - 提供只读访问
    public int getCorePoolSize() {
        return corePoolSize;
    }
    
    public int getMaximumPoolSize() {
        return maximumPoolSize;
    }
    
    public long getKeepAliveTime() {
        return keepAliveTime;
    }
    
    public int getQueueCapacity() {
        return queueCapacity;
    }
    
    public String getThreadNamePrefix() {
        return threadNamePrefix;
    }
    
    public boolean isAllowCoreThreadTimeOut() {
        return allowCoreThreadTimeOut;
    }
    
    /**
     * 建造者模式 - 提供链式调用的配置方式
     * 优点：参数清晰、易于使用、支持默认值
     */
    public static class Builder {
        // 设置合理的默认值
        private int corePoolSize = 2;
        private int maximumPoolSize = 10;
        private long keepAliveTime = 60 * 1000; // 60秒
        private int queueCapacity = 100;
        private String threadNamePrefix = "custom-thread-pool";
        private boolean allowCoreThreadTimeOut = false;
        
        /**
         * 设置核心线程数
         * @param corePoolSize 核心线程数
         * @return Builder实例，支持链式调用
         */
        public Builder corePoolSize(int corePoolSize) {
            this.corePoolSize = corePoolSize;
            return this;
        }
        
        /**
         * 设置最大线程数
         * @param maximumPoolSize 最大线程数
         * @return Builder实例，支持链式调用
         */
        public Builder maximumPoolSize(int maximumPoolSize) {
            this.maximumPoolSize = maximumPoolSize;
            return this;
        }
        
        /**
         * 设置线程空闲时间
         * @param keepAliveTime 空闲时间（毫秒）
         * @return Builder实例，支持链式调用
         */
        public Builder keepAliveTime(long keepAliveTime) {
            this.keepAliveTime = keepAliveTime;
            return this;
        }
        
        /**
         * 设置队列容量
         * @param queueCapacity 队列容量
         * @return Builder实例，支持链式调用
         */
        public Builder queueCapacity(int queueCapacity) {
            this.queueCapacity = queueCapacity;
            return this;
        }
        
        /**
         * 设置线程名前缀
         * @param threadNamePrefix 线程名前缀
         * @return Builder实例，支持链式调用
         */
        public Builder threadNamePrefix(String threadNamePrefix) {
            this.threadNamePrefix = threadNamePrefix;
            return this;
        }
        
        /**
         * 设置是否允许核心线程超时
         * @param allowCoreThreadTimeOut 是否允许核心线程超时
         * @return Builder实例，支持链式调用
         */
        public Builder allowCoreThreadTimeOut(boolean allowCoreThreadTimeOut) {
            this.allowCoreThreadTimeOut = allowCoreThreadTimeOut;
            return this;
        }
        
        /**
         * 构建ThreadPoolConfig实例
         * @return 配置好的ThreadPoolConfig实例
         */
        public ThreadPoolConfig build() {
            return new ThreadPoolConfig(this);
        }
    }
    
    /**
     * 创建默认配置的Builder
     * @return 带有默认配置的Builder实例
     */
    public static Builder builder() {
        return new Builder();
    }
    
    @Override
    public String toString() {
        return "ThreadPoolConfig{" +
                "corePoolSize=" + corePoolSize +
                ", maximumPoolSize=" + maximumPoolSize +
                ", keepAliveTime=" + keepAliveTime +
                ", queueCapacity=" + queueCapacity +
                ", threadNamePrefix='" + threadNamePrefix + '\'' +
                ", allowCoreThreadTimeOut=" + allowCoreThreadTimeOut +
                '}';
    }
}

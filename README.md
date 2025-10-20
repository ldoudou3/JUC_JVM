一个轻量版的 “简易版 ElasticJob + XXL-Job”，
核心思路是：你自己实现任务调度、线程池执行、任务重试与监控，再结合 JVM 调优手段做性能提升。

一、项目目标
并发控制 (JUC):手写线程池、任务队列、线程安全调度器
内存模型理解:分析线程共享数据（volatile / CAS / synchronized）
GC 调优:压测下优化对象生命周期与堆分配策略
性能调优:使用 Arthas / JFR / jmap 等工具分析 CPU、内存热点
可视化监控:提供实时任务执行状态与 JVM 指标面板（Grafana/Prometheus）

三、核心技术点拆解
1️⃣ 手写线程池（替代 ThreadPoolExecutor）

支持核心线程数、最大线程数、阻塞队列、拒绝策略；

使用 ReentrantLock + Condition 实现任务等待；

自定义工作线程类（WorkerThread）；

支持动态扩容与销毁。

🧠 学到什么：

AQS 原理、线程生命周期管理；

任务队列模型（生产者-消费者模式）；

线程池性能调优（核心参数分析）。

2️⃣ 任务调度中心

基于 DelayQueue 或 ScheduledExecutorService；

支持固定频率 / cron 表达式调度；

失败自动重试 + 任务状态持久化（可用 H2/MySQL）。

🧠 学到什么：

并发安全容器（BlockingQueue / DelayQueue）；

原子类与 volatile 的正确用法；

调度系统架构设计。

3️⃣ JVM 调优与监控

压测时模拟数千个任务并发执行；

使用 JVM 参数调优（-Xms / -Xmx / -XX:+UseG1GC 等）；

收集 GC 日志、堆转储分析；

Arthas / jvisualvm / JFR 分析内存泄漏点；

可选：接入 Prometheus + Grafana 展示线程池和 GC 统计图。

🧠 学到什么：

GC 算法（G1 vs CMS vs ZGC）；

JVM 堆分代机制；

性能瓶颈定位（CPU vs 内存 vs 锁）。

# -----------------------------------------------------------------------------------

# 第一步：创建线程池配置类
ThreadPoolConfig 类中定义了线程池所有核心参数
# 第二步：定义拒绝策略接口和实现类
当线程池和队列都满了，新任务需要被拒绝时，我们提供不同的处理方式。
#  第三步：实现任务队列接口和阻塞队列
这是线程池的核心组件，负责存储待执行的任务。
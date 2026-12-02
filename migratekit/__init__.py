"""迁移原型：从行表库 (RowTable) 搬到分片键值库 (ShardedKV)。

模块划分：
- model      领域模型、稳定 ID、虚拟时钟、分片哈希
- errors     异常类型（跨库超时 / 版本冲突 / 去重冲突）
- faults     故障剧本与注入点（提交前中止 / 提交后回包丢失 / 通知回包丢失）
- stores     旧行表库 RowTableStore 与 新分片 KV 库 ShardKVStore
- service    写入服务：数据库变更 / 去重凭据 / 待补送通知 三个独立提交点
- migration  全量回填、双向 CDC、检查点、代次路由与超时判定
- notify     延迟通知总线、补送泵、投递去重台账
- reconcile  对账与冲突修复（补偿回退）
- drill      “同窗口冲突 + 回退”迁移演练剧本
- cli        命令行入口
"""

__version__ = "0.1.0"

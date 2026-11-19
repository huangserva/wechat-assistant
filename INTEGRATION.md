# 微信雷达独立处理与工作台 API 接入

本机运行链路：

`本机微信 → wechat-assistant 独立来源服务（18766）→ 微信雷达 API（3000/api/source）→ 内容工作台（8766）`

微信来源服务独立常驻，拥有采集控制、会话理解、商单归属校验、持续线索、增量/复查检查点、雷达话题、知识、本人消息画像，以及工具禁用的 Pi 模型执行器。工作台负责定时频率、模型选择、人工核对和跨来源事项，通过雷达 API 提交任务、查询回执及结果；不在工作台进程内启动微信分析器，不提供重复分析的备用路径。

微信雷达自身的微信线索与分析状态直接读取来源服务，无需内容工作台运行。工作台的定时器关闭时不会产生新的定时触发，但已经交给来源服务的任务独立执行，CLI 也可以触发已配置的任务。来源服务启动由 macOS LaunchAgent 管理。

## API 与 CLI

雷达统一 API（本机 `http://127.0.0.1:3000`）：

- `GET /api/source/status`：各阶段实际覆盖、待处理数量、当前任务与独立执行进程。
- `GET /api/source/results?kind=clues&category=business&offset=0&limit=30`：带原编号及引用的结果，kind 支持 clues/topics/knowledge/profile。
- `POST /api/source/run`，正文 `{"kind":"clues"}` 或 `{"kind":"radar"}`：触发唯一已配置且启用的任务。
- `GET /api/source/jobs/<run_id>`：真实执行回执；queued/running 不代表分析完成。
- `POST /api/source/jobs/<run_id>/cancel`：停止任务，保留已完成结果与检查点。
- `GET/POST /api/source/capture`：采集状态或触发采集，不涉及取钥。

写请求必须携带同源 Origin、`X-Article-Studio: 1`。代理到独立服务时改用其同源 Origin 与 `X-Wechat-Source: 1`。不接受客户端模型密钥、任意命令、原文或范围覆盖。工作台调度通过 run_id/task_id 引用既有不可变运行快照。

项目根目录的 CLI：

```sh
python3 -m wechat_source --workspace "$WORKSPACE" status
python3 -m wechat_source --workspace "$WORKSPACE" results --kind clues --category business
python3 -m wechat_source --workspace "$WORKSPACE" run --kind radar
python3 -m wechat_source --workspace "$WORKSPACE" job <run_id>
```

status/results 可离线只读已有 SQLite；run/job 调用微信雷达 API，无需工作台进程。模型由独立服务在内存读取原来的私有注册表，来源配置、任务请求、结果及 CLI 中不保存密钥。两端通过文件锁串行调用同一模型，避免微信和 GitHub 后台分析争抢。

## 存储与兼容边界

迁移保留原共享目录：knowledge/knowledge.db、clues/clues.db、clues/wechat-analysis.db、radar-analysis/assistant.db。不会复制数据库、清空检查点或重发旧消息。服务加载现有的原文、冻结引用与线索存储适配器，以及现有 Pi SDK worker 文件；这些是本地库/运行依赖，不是对工作台 HTTP 服务或工作台进程的依赖。分析代码与执行进程属于 wechat-assistant。

人工分类、确认、已读、事件和待办仍由工作台管理。来源服务遵守原人工修订和版本校验，不自动确认商单、接受待办、安排外部日历或发飞书。两类分析各自记录检查点，处理数量不能相加冒充覆盖率。未知覆盖保持 null，断流或待分析不能显示成“没有商单”。

部署配置：工作台 workspace/sources/wechat.json 的 service_url 指向微信雷达；雷达 WECHAT_RADAR_SOURCE_URL 指向独立来源服务。module_dir 仅供已有兼容库与 GitHub Pi 共用基础设施定位。独立服务启动参数指定 workspace、adapters、worker 和 model-config 的已有路径。

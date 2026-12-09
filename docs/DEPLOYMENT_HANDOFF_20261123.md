# MediaCrawler ECS 部署交接手册

更新时间：2026-11-25（Asia/Shanghai）
适用环境：ECS 生产部署和本地 SSH 隧道访问。

## 当前已验证状态

| 项目 | 值 |
| --- | --- |
| ECS | `10.101.2.39` |
| SSH 用户 | `brand` |
| SSH 私钥 | `C:\Users\WIN11\.ssh\birdie_ecs_ed25519` |
| 项目根目录 | `/home/brand/birdie-return-home-crawler` |
| 当前 release | `20261125-xhs-share-poi-01` |
| 本地 WebUI | `http://127.0.0.1:8790/` |
| 生产数据库 | 现有 MySQL 实例中的 `media_crawler` |
| 数据库迁移 | `20261125_xhs_app_place_01` |
| Worker 槽位 | 2 |
| 已核验数据 | 61 篇小红书笔记、3,117 条评论 |
| 本次数据库备份 | `/home/brand/birdie-return-home-crawler/backups/media_crawler_20261125-xhs-share-poi-01_20261124T170029Z.sql.gz` |

SSH 登录和隧道命令如下。凭据只从本机私钥和 ECS 运行时文件读取。

```powershell
$key = 'C:\Users\WIN11\.ssh\birdie_ecs_ed25519'
ssh -o BatchMode=yes -o IdentitiesOnly=yes -i $key brand@10.101.2.39
ssh -N -o ExitOnForwardFailure=yes -o ServerAliveInterval=30 `
  -o IdentitiesOnly=yes -i $key `
  -L 127.0.0.1:8790:127.0.0.1:8790 brand@10.101.2.39
```

## 小红书元数据修复

`nickname` 保存小红书公开展示的作者或评论者昵称。旧版在写库前调用了 `mask_nickname()`。含星号的存量昵称只能通过重新读取原笔记或评论补全。按用户选择，本次限于验证样本。

`location` 保存笔记上的公开地点。如果桌面详情缺少地点，Worker 会在当前会话中读取该笔记的手机版分享页，核对笔记 ID 后提取 `noteData.data.noteData.poi.name`。`app_location_label` 保存人工在 App 核对的完整标签。公开地点变化时，系统清除先前核对的标签。WebUI 和 CSV、JSON 导出均提供这两个字段。

线上任务「西海小学地点核对」（`afcd6d36-271c-4a40-babe-519f775084a2`）只处理笔记 `6b027181000000002a02facc`，关闭了评论和媒体下载。MySQL、WebUI、CSV、JSON 已逐项核对。

| 字段 | 核验值 | 来源 |
| --- | --- | --- |
| 作者昵称 | `kittyhii^` | 笔记详情 |
| 笔记地点 | 西海小学 | 手机版公开分享页 |
| App 地点（人工核对） | 佛山·西海小学 | 用户在小红书 App 核对 |

桌面详情中的「广东」是 IP 属地。上线后库中有 1 篇笔记带公开地点，57 篇笔记和 3,116 条评论的昵称仍含星号。发布镜像通过 157 项回归测试，独立 MySQL 8.4 临时实例通过多 Worker 并发领取与去重测试。发布前的 `media_crawler` 备份已通过 gzip 和 SHA-256 校验。

## 共享 MySQL 凭据轮换

2026-11-25 已轮换 `root`、`birdie`、`asset_disposal_app`。共享实例的本地与网络 root 登录以及两个业务账号共 4 个授权项均已用新连接验证。MySQL 对每项旧登录均返回 1045，辅助密码数为 0。

已核对 Birdie API、物料 Worker、采集调度器和采集 Worker，以及资产处置 API、迁移连接和采集器。展示服务和 MediaCrawler 使用各自的数据库账号，也已核验重连。轮换保留了原镜像、数据卷、网络和数据库授权。

## 服务和数据边界

Compose 服务为 `api`、`scheduler` 和两个 `worker`。API 映射 ECS 回环端口 `8790`，MySQL 不暴露到主机或公网。Worker 每个领取一个分片，使用独立账号 profile 和隔离子进程。Scheduler 每 5 秒处理心跳、过期租约和自动恢复。

```text
浏览器 / WebUI
       │ SSH 隧道 → 127.0.0.1:8790
       ▼
ECS API ───────────────┐
       │ MySQL 事务     │ WebSocket / REST
       ▼                │
media_crawler ← Scheduler ← Worker × 2
       ▲                    │
       │                    ├─ 账号 profile
       │                    ├─ 代理池与租约
       │                    └─ 小红书 / 抖音 / 贴吧 / 微博
       └─ 任务映射、检查点、事件、结果查询
```

共享目录只保留运行数据。账号 profile 位于 `shared/browser_data/accounts/<platform>/<account_id>/`，二维码位于任务租约对应的临时卷，结果文件位于 `shared/data/tasks/`。Cookie、代理认证和会话密钥由 `shared/mysql.env`、`shared/sessions.env` 等运行时文件注入，不写入仓库或日志。

## 发布和回滚

发布目录结构如下。

```text
/home/brand/birdie-return-home-crawler/
├── current -> releases/<release>
├── releases/<release>/source/
├── releases/<release>/release.tgz
├── releases/<release>/source/sources.sha256
├── shared/
├── backups/
└── deploy.lock
```

激活前必须确保没有 `queued`、`running`、`awaiting_login`、`pausing` 或 `stopping` 任务。每个 release 需要先构建镜像并写入 `image-id.txt`，再执行：

```bash
cd /home/brand/birdie-return-home-crawler/releases/<release>
bash source/deploy/ecs/activate.sh <release>
```

脚本会备份 `media_crawler`、校验备份 SHA-256、执行增量迁移、导入旧版浏览器 profile、启动 API/Scheduler/两个 Worker，并检查数据库、结果查询和全部 WebUI 资源。`release-manifest.json` 记录镜像、归档、数据库备份和上一版本。失败时会恢复上一版本容器并保留现场。需要指定其他已验收回退版本时设置 `MEDIACRAWLER_ROLLBACK_RELEASE`。

常用核验命令如下。

```bash
root=/home/brand/birdie-return-home-crawler
readlink -f "$root/current"
export MEDIACRAWLER_RELEASE=$(basename "$(readlink -f "$root/current")")
export MEDIACRAWLER_STATE_DIR=$root/shared
docker compose -p birdie-return-home-crawler \
  -f "$root/current/source/deploy/ecs/docker-compose.yml" ps
curl -fsS http://127.0.0.1:8790/api/health
python3 "$root/current/source/deploy/ecs/verify_webui.py" \
  "$root/current/source/api/webui" http://127.0.0.1:8790
```

## 任务和数据验收

- `GET /api/tasks` 查看任务状态，任务级操作为 `start`、`pause`、`resume`、`stop`、`retry` 和 `reset`。
- `GET /api/tasks/{task_id}/qrcode` 在任务进入 `awaiting_login` 后读取专属二维码。
- `GET /api/tasks/{task_id}/results` 查询任务映射结果，`/export?format=csv` 或 `json` 导出。
- `GET /api/data/records?platform=xhs&kind=content` 查询所有历史小红书内容，`kind=comments` 查询评论。
- `/ws/tasks` 提供任务看板快照，`/ws/tasks/{task_id}` 提供任务详情和增量日志。

断点在分页完成后写入 `crawler_checkpoints`。内容和评论映射分别按 `(task_id, platform, content_id)`、`(task_id, platform, comment_id)` 去重，任务配额跨关键词、账号和分片累计。Worker 心跳过期后，Scheduler 按任务恢复策略重新入队或等待人工继续。

## 本地二次开发

SQLite 仅用于本地开发和单 Worker 测试。生产使用 `media_crawler` MySQL。前端在 `webui` 目录运行 `npm ci` 和 `npm run build`，后端测试使用项目锁定的 `uv` 环境。构建后的静态资源位于 `api/webui/`，发布脚本会校验入口 HTML 引用的每个同源资源。

架构图见 [部署与运行架构图](mediacrawler-architecture.html) 和 [可编辑 draw.io 源图](mediacrawler-architecture.drawio)。

禁止提交 `.env`、`shared/*.env`、Cookie、代理认证、SSH 私钥、数据库密码和浏览器 profile。平台账号登录必须使用平台允许的二维码或 Cookie 流程。

## 2026-11-28 后台管理与任务数据优化

已发布版本 `20261128-admin-console-01`，数据库迁移为 `20261128_task_cleanup_01`。

- 前端采用侧栏导航、任务统计、搜索筛选表格、独立详情和确认弹窗，覆盖任务管理、数据管理、账号中心和代理池中心。
- 新增 `GET /api/tasks/summary`、任务名称搜索、`DELETE /api/tasks/{task_id}/results` 和 `DELETE /api/tasks/{task_id}?delete_results=false`。数据清理重置进度，任务删除默认保留平台记录，可选择同时删除。共享记录通过事务保护。
- 新增精确日期、城市 / 地点关键词、关键词 OR / AND。日期按北京时间包含起止当天。城市匹配地点与内容文本。精确条件在入库前校验，详情见 `deploy/ecs/README.md`。
- 新增附件清理表。Scheduler 挂载共享 data 目录，先隔离待清理目录，再删除附件。清理请求携带独立标识，支持失败重试及多调度器并发。
- 最终镜像通过 241 项自动化回归。独立 MySQL 验证迁移、筛选、共享数据删除、重置、任务删除和多进程配额去重。前端 build 通过。
- ECS 浏览器验收通过任务内容和评论预览、JSON 导出、取消删除、删除数据、删除任务、AND / 日期 / 城市配置，以及账号和代理导航、窄屏布局。验收使用临时数据，结束后已核验清理完成。
- 上线后 API、Scheduler、两个 Worker 健康，MySQL 可查询 61 篇小红书笔记、3,117 条评论，附件待清理数为 0。
- 数据库备份已校验，路径为 `/home/brand/birdie-return-home-crawler/backups/media_crawler_20261128-admin-console-01_20261128T091607Z.sql.gz`。上一版本 `20261125-xhs-share-poi-01` 保留用于回滚。

## 2026-11-28 Worker 与任务条件编辑

`20261128-worker-controls-01` 增加 Worker 详情及暂停、恢复接单，数据库版本为 `20261128_worker_controls_01`。后续 `20261128-query-builder-01` 增加任务配置编辑和组合筛选，使用相同数据库版本。

- 发布时间提供 1、7、30、180、365 天五个范围，以本次首次启动时间为基准，断点恢复沿用原时间范围。
- 城市通过本地目录搜索下拉框选择，提供 369 个城市及省直辖地区条目，支持全称和简称匹配。具体地点可选择自定义文字。
- 关键词采用两层分组，组内和组间都可选择 AND / OR，界面显示完整表达式，后端生成搜索分片并在入库前校验完整条件。
- `PATCH /api/tasks/{task_id}` 支持草稿及已退出任务的配置编辑，核对配置指纹，保留任务 ID、结果映射及累计数量，重建分片和检查点，任务回到草稿。
- 结果查询通过外连接关联分片，支持编辑后查询与导出历史内容和评论。旧关键词规则、绝对日期和平台筛选继续兼容。
- 138 项回归通过，独立 MySQL 验证配置编辑、分片重建、结果保留、查询筛选和并发配额，前端构建及隔离浏览器验收通过。生产发布使用 `activate.sh` 自动备份，备份路径见该发布目录的 `database-backup.txt`。

操作说明见 `deploy/ecs/README.md`。

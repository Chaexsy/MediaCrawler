# MediaCrawler 多任务采集工作台

## 使用工作台

在开发机打开 SSH 隧道，再访问 [采集工作台](http://127.0.0.1:8790/)。隧道命令在 PowerShell 中运行，关闭该进程会断开访问。

```powershell
ssh -N -o ExitOnForwardFailure=yes -o ServerAliveInterval=30 -o IdentitiesOnly=yes -i "$env:USERPROFILE\.ssh\birdie_ecs_ed25519" -L 127.0.0.1:8790:127.0.0.1:8790 brand@10.101.2.39
```

1. 在「账号中心」点击「添加账号」，选择平台和允许操作，点击「扫码登录」。系统优先显示平台昵称，支持备注名。高级设置可选填每日请求上限和有效期。收起登录弹窗后可点「查看验证」重新打开。
2. 在「任务管理」点击「新建任务」，选择平台、已有账号和目标，保存后点击「开始」。任务列表和统计按 `purpose=crawl` 查询采集任务。暂停、停止后均可点击「继续」沿用断点。「从头开始」会清空该任务的进度和结果归属，历史平台数据仍可查询。
3. 在「数据管理」按平台、任务、关键词或采集账号筛选，选择「内容」或「评论」可预览、导出。查看迁移前的记录时选择「全部数据（含历史）」和「全部账号」。

## 原始响应留存

小红书、抖音、微博、贴吧、哔哩哔哩、快手、知乎在采集接口响应进入解析、字段提取和任务筛选前，保存收到的完整响应体、响应头、完整来源 URL、状态码、时间和 SHA-256。搜索分页、详情、评论、作者、分享页和错误响应都使用这条路径，贴吧浏览器采集同时保存抓取到的页面文本及 DOM。每次收到响应均建立独立记录，重复命中、内容更新和任务新轮次保留各次原始版本。图片、视频的原始 URL 及所有未建模字段随接口响应完整保存，媒体文件下载继续按任务媒体配置执行。

工作台「数据管理 → 原始响应」按当前平台、任务查看归档。正文预览显示前 100 KB，完整响应下载保留 HTTP 客户端解压后的原始字节，完整元信息下载使用 JSON，并以 Base64 表示响应体。预览按纯文本显示。发布前已丢弃的历史字段需重新获取平台响应才能补充。

生产索引位于 MySQL `crawler_raw_responses`，归档位于 `shared/data/raw_responses/<platform>/<年>/<月>/<日>/`。文件经 gzip 压缩，再使用运行时 `MEDIACRAWLER_SESSION_KEY` 加密，API 和 Worker 共享该目录及密钥。文件原子落盘并校验持久化后写索引，随后进入业务处理。磁盘或索引写入失败会中断采集，保留当前检查点。索引故障时已经写出的完整文件可通过 `python -m database.raw_archive --reindex` 重建索引。发布备份包含数据库、已有原始归档及账号目录。

CLI 使用同一留存链路，默认目录为 `data/raw_responses`，可用 `MEDIACRAWLER_RAW_DIR` 指定目录。CLI 的归档索引使用任务仓库配置，默认本地 SQLite，配置运行时密钥后启用加密，未配置密钥时以仅属主可读写的压缩文件保存。原始归档持续保留，任务及结构化结果清理后仍可从平台的「全部数据」范围查看。归档和索引均需纳入常规备份。

激活前按日期预复制原始响应，停服后补齐增量并核对 MySQL 归档路径。`raw-backup.txt` 指向包含数据库和浏览器备份校验值的快照清单。默认目录是 `backups/raw-store`，`MEDIACRAWLER_RAW_BACKUP_DIR` 可指定已挂载的异机备份目录。保留完整的 `objects` 目录、清单、同一批数据库与浏览器备份及对应的运行时密钥。快照共享不可变文件，单份清单不能独立恢复。

在发布目录执行以下命令可全量复核文件哈希并恢复到新的空白路径。`manifest` 也可指定旁边有 `.sha256` 的旧版 `.tar.gz` 文件。恢复演练使用隔离数据库，在恢复副本上验证解密及 `python -m database.raw_archive --reindex`。

```bash
manifest=$(cat raw-backup.txt)
python3 source/deploy/ecs/raw_backup.py verify "$manifest"
python3 source/deploy/ecs/raw_backup.py restore "$manifest" /tmp/birdie-restore/raw_responses
```

## 后台任务与查询配置

「任务管理」提供任务名称搜索、平台和状态筛选。点击任务名称或「管理」打开详情，操作启停、恢复、查看二维码和实时日志。点击列表的「数据」进入该任务的内容与评论，可预览全部字段并导出 CSV 或 JSON。

过滤日志显示内容 ID、标题或正文摘要及时间、地点排除原因。标题合并为单行，超过 200 字时截断并显示省略号。

全部七个平台的内容、评论及哔哩哔哩动态保存统一的 `province`、`city`、`region_source` 和 `region_evidence` 字段。地区优先依据人工核对的地点和平台地点，再识别标题、正文及标签中的明确省市名称。文本同时提及多个城市时，仅在省份一致时保留省份。小红书内容和评论额外保存平台公开展示的 `ip_location`，前述来源缺少明确地区时使用该属地补全省份，来源记为 `ip_location`。省市目录覆盖中国内地，并支持香港、澳门、台湾省级属地。海外名称保留供查看。

数据管理提供省份、城市及未识别选项，列表和详情显示省市，任务查询及 CSV / JSON 导出沿用筛选条件。评论按自身文本识别地区。迁移 `20261207_note_regions_01` 为全部结果表增加字段及索引，并从已保存的地点和内容分批补齐历史记录。数据库结果支持小红书、抖音、微博、贴吧、哔哩哔哩、快手和知乎查询。

小红书详情缺少地点或公开属地时，通过同一登录会话的分享页补充一次。列表和详情展示原始 IP 属地及省市来源。仅返回「辽宁」等省级属地时，省份为「辽宁省」，城市留空，界面显示「属地仅到省级」。有更具体的地点或文本地区时继续采用其省市，同时展示原始 IP 属地，方便核对两种信息。

迁移 `20261207_xhs_ip_location_01` 为小红书内容和评论增加公开属地列。已有属地且省份为空的记录按保存值补齐。历史版本丢弃的属地需要后续重新获取笔记详情才能补全，迁移仅使用库内已有证据。当前任务的详情完成标记仍参与去重，继续任务会跳过已保存详情。

新建任务支持以下条件。

- 关键词支持分组，组内和组间都可选择 AND / OR，并实时预览搜索表达式。例 `(鹦鹉 AND 主人) OR (小鸟 AND 收留) OR (小鸡 AND 主人)` 会建立三个搜索分片。组间为 AND 时沿用必需条件搜索策略，避免展开为大量重复请求。关键词组合用于平台搜索，平台决定匹配与返回范围。返回内容依次经过时间、地点、业务 ID 去重和配额检查，同一内容在任务中计数一次。
- 发布时间支持一天内、一周内、一个月内、半年内和一年内，分别按 1、7、30、180、365 天计算，也可保持不限。每轮首次领取分片时计算时间范围，精确到秒，暂停继续、扫码恢复和重试沿用当轮范围。定时运行和「运行新一轮」按新的实际启动时间重算。小红书读取 `time`，抖音和微博读取 `create_time`，贴吧读取 `publish_time`。缺失或无法识别发布时间的内容会排除。历史自定义日期配置继续生效，编辑时可保留原范围。
- 城市 / 地点通过搜索下拉框选择。内置目录包含中国内地 31 个省级地区下的 369 个城市及省直辖地区条目，支持城市名称和省份文字搜索。学校等具体地点可选择自定义地点。选中的城市会匹配全称和简称，例如「佛山市」可匹配「佛山·西海小学」。匹配字段为内容地点、标题、正文及标签，排除原因记录到任务日志。
- 平台原生排序、笔记类型和频道可与上述搜索条件组合使用，入库校验已配置的时间与地点。旧版 API 的平铺关键词、绝对日期和抖音原生时间筛选继续兼容。

任务内容上限默认不限，表单留空或 API 提交 `content_limit: null` 即可。填写数字时按整项任务去重计数限制，全部关键词共享额度。

任务详情提供「编辑配置」。暂停或停止任务并等待全部分片退出后可编辑，草稿可直接修改。仅修改内容上限时保留分片、结果归属及检查点。如果放宽已经达到的上限，任务进入暂停状态等待手动继续，重新从配置起始页分页以补齐此前被配额截断的内容，保留详情、评论检查点及原发布时间基准，按业务 ID 去重。修改其他配置后沿用任务 ID 和平台，回到草稿，并按新配置重建分片及检查点。已经采集的内容、评论和累计数量会保留，新条件作用于后续采集，任务总配额继续累计。API 使用 `PATCH /api/tasks/{task_id}`，提交完整配置和读取时的 `expected_fingerprint`，配置已变化时返回冲突提示。城市搜索接口为 `GET /api/config/cities?q=佛山`。

「删除任务数据」会清除本任务的内容和评论关联、检查点及计数，并重置为草稿。「删除任务」默认保留平台数据，可勾选同时删除关联数据。两种操作都会清理任务导出文件及下载媒体。数据删除以当前任务映射为依据，其他任务使用的记录和仍有关联评论的内容会保留。操作前需停止任务并等待全部分片退出。

附件清理由 Scheduler 从 `crawler_artifact_cleanup` 表读取，失败会重试。清理期间文件浏览接口隐藏相关附件，任务重新开始操作会提示稍后重试。Scheduler 因此需要挂载共享 `data` 目录。

## 小红书搜索时间

小红书搜索传入原生 `filter_note_time` 条件，一天、一周和半年使用对应选项，一个月使用半年粗筛，一年使用平台全量范围，再按任务时间范围精确校验。相对时间选项跨天和恢复后保持所选档位。历史绝对日期仍根据起点选取覆盖范围。原生筛选变化会从配置起始页建立新搜索，原有内容映射与分片统计保留。列表卡片包含明确的完整发布日期且在范围外时，可跳过详情请求。详情已保存的笔记复用检查点。每页日志显示新增、重复、时间排除、地点排除和详情未获取数量。时间排除日志附平台返回的发布时间，缺失时标明原因。平台连续三次返回相同 ID 集合时，记录原因并结束该关键词。

## 定时运行与采集轮次

新建或编辑任务可设置「按间隔定时运行」，`schedule_interval_minutes` 支持 5 至 525600 分钟，留空为手动运行。保存后任务为草稿，点击「开始」运行首轮。Worker 实际领取首个分片时确定本轮 `started_at`、递增 `run_number`，并计算 `next_run_at`。每轮启动日志记录北京时间范围和小红书原生时间档位。

Scheduler 每 5 秒检查到期且已完成的任务，原子加入下一轮队列。上一轮未结束时等待，错过多个间隔后只补一轮。暂停或停止会挂起定时运行，继续后恢复。等待登录、失败和中断时先按当前轮恢复策略处理。任务达到累计内容上限后定时运行挂起。

「运行新一轮」对应 `POST /api/tasks/{task_id}/run`，适用于已退出的采集任务。它将全部分片从配置的起始页重新执行，保留内容、评论、分片归属、已保存详情标记及累计配额，通过原映射表去重。分页和评论检查点按新轮次重建。任务详情显示当轮时间范围及下轮计划。迁移 `20261207_task_schedule_01` 为已有任务默认保留手动运行。

## Worker 管理

小红书任务详情中的「重新扫码并继续」调用 `POST /api/tasks/{task_id}/shards/{shard_id}/reauth`。登录请求沿用当前任务、分片、账号和代理配置，在原详情页显示二维码，扫码校验通过后自动继续。重复点击复用同一登录请求。操作会清除这个账号的 `web_session` Cookie 以重新展示二维码，超时后可重试。

小红书、抖音、微博统一使用 Playwright 1.65.3 配套的有界面 Chromium，Docker 基础镜像同时锁定版本和摘要。ECS 使用 Xvfb 1280×800，浏览器视口及屏幕为 1280×800、缩放为 1、语言为 zh-CN、时区为 Asia/Shanghai。Worker 面板的环境检查展示实际浏览器、系统、显示与字体摘要。

搜索、详情、评论和登录检查经过账号请求锁，最低间隔 5 秒。幂等读取的连接失败及 HTTP 502、503、504 最多重试两次，等待 5 秒和 15 秒。HTTP 429 保存等待期限并暂停，需要用户确认后继续。账号限制、登录失效、安全验证和含义不明确的访问错误使用独立风险状态，账号中心提供异常记录、限制登记和处理确认。

遇到安全验证时保留原浏览器和分片。已返回的同域官方验证地址可在人工面板中打开。用户操作后检查被拦截的原请求，业务响应有效后恢复原流程。收起面板保留会话及原截止时间。人工等待上限为 10 分钟，超时保存断点并释放 Worker。验证事件和原始响应关联账号及任务，风险状态独立于登录状态。

### 钉钉「家人」群与手机验证

Worker 在人工验证窗口就绪时向「家人」群的加签机器人发送一次通知。发布时在 ECS 的 `shared/verification.env` 配置以下三项，文件权限设为 `0600`，由 Compose 注入两个 Worker。群归属由群内机器人 Webhook 决定。

| 变量 | 取值 |
|---|---|
| `MEDIACRAWLER_DINGTALK_FAMILY_WEBHOOK` | 「家人」群机器人设置中的完整 Webhook 地址 |
| `MEDIACRAWLER_DINGTALK_FAMILY_SECRET` | 同一机器人的加签密钥 |
| `MEDIACRAWLER_VERIFICATION_ORIGIN` | 手机可访问的源地址。当前公网入口使用 `https://birdie.chenenlabs.com`，由 Worker 拼接 `/verify` 和短期凭证 |

手机点击通知里的「打开安全验证」即可操作原浏览器。其他设备正在控制时可点「在此窗口接管」。放大后可切换「移动画面」调整位置，再点「返回操作」。完成后点「检查并继续」。链接沿用原会话截止时间，任务暂停、会话替换或复核成功后控制权限结束。页面导航或图片请求只有受限状态、没有交互会话时，通知提供只读的「查看验证状态」。通知结果可查任务日志，缺少 Webhook 时关闭推送。

公网 HTTPS 入口复用 Birdie 业务 API 的 `app/verification_gateway.py`。网关只接收来自 `CRAWLER_VERIFICATION_PROXY_IP` 的 HTTPS 转发，校验 Host 及交互请求的 Origin。公网 Nginx 需传递 Host、Origin、Authorization、`X-Forwarded-Proto: https` 和 WebSocket Upgrade。将该变量设为空并重建 Birdie API 可关闭入口。

网关通过 `birdie-internal` 连接 `birdie-return-home-crawler-api-1:8080`，只转发 `GET /verify`、页面声明的 `GET /verify/assets/` 资源、`POST /api/verification/mobile`、`POST /api/verification/mobile/control` 和 `WSS /api/verification/mobile/frames`。裸地址只显示打开方式。完整链接中的 `#` 片段包含短期操作权限，HTTP 使用 Bearer，WebSocket 在首条消息提交凭证。只在群内打开完整链接。

任务列表和详情提供「暂停并切换账号」。全部分片退出后按名称选择同平台账号，点击「确认切换」。工作台调用 `POST /api/tasks/{task_id}/switch-account`，传入 `mode=assign`、`account_id`、`expected_account_name`、`request_id`、`expected_fingerprint` 和 `expected_checkpoint_version`。服务端核对账号名称、占用、风险、配置和进度，保存后任务保持暂停。旧客户端仍可先调用 `POST /api/tasks/{task_id}/switch-account/login`，使用相同请求编号提交原有的登录验证式切换。

切换只更新账号分配和未完成分片的分页断点。已完成分片、任务轮次、时间基准、已有数据及首次采集账号保留。开始或继续时校验账号操作范围、有效期、风险和额度，已绑定共享规则的账号同时执行共享限制。未完成分页从配置起始页重扫，任务映射负责去重。

「登出」会暂停关联任务，等待所有分片退出，由 Worker 清理 Glimmer 本地登录数据并保留绑定。未登录账号可移入回收站，恢复时仅恢复配置，需重新扫码并在任务中选择账号。清理失败时在账号列表点击「重试清理」。发布过程不自动导入旧浏览器目录，回滚时应隔离已登出或删除的旧会话。

新增接口包括 `POST /api/tasks/{task_id}/switch-account`、`GET /api/accounts/{account_id}/risk-events`、`POST /api/accounts/{account_id}/risk-review` 和 `GET /api/workers/{instance}/environment`。迁移版本为 `20261208_browser_accounts_01`。

## ECS 部署

爬虫根目录为 `/home/brand/birdie-return-home-crawler`。API、Scheduler 和两个 Worker 使用同一个发布镜像。生产数据库为现有 MySQL 实例内的 `media_crawler`。运行配置在 `shared/mysql.env` 和 `shared/sessions.env`，后者保存 Cookie 和代理凭据的加密密钥。账号 profile 位于 `shared/browser_data/accounts/<platform>/<account_id>`，任务附件位于 `shared/data`。两个 Worker 通过 MySQL 事务领取分片，扫码图片通过共享临时卷提供给 API。

每个发布目录保留 `source/`、源码清单 `sources.sha256`、归档校验值、经过测试的 `image-id.txt` 和激活后的 `release-manifest.json`。在已构建并校验镜像的发布目录运行 `bash source/deploy/ecs/activate.sh <release>`。脚本在停止采集服务后备份数据库，校验备份，按需运行 Alembic 迁移，并在更新 `current` 前检查容器、数据查询及前端文件。`database-backup.txt` 记录本次备份路径。

```bash
cd /home/brand/birdie-return-home-crawler/current
export MEDIACRAWLER_RELEASE=$(basename "$(pwd -P)")
export MEDIACRAWLER_STATE_DIR=/home/brand/birdie-return-home-crawler/shared
docker compose -p birdie-return-home-crawler -f source/deploy/ecs/docker-compose.yml ps
curl -fsS http://127.0.0.1:8790/api/health
python3 source/deploy/ecs/verify_webui.py source/api/webui http://127.0.0.1:8790
```

### 历史版本与备份归档

ECS 上的 `brand` 用户每天北京时间 03:25 运行 `archive_history.py run`，处理鸟宝回家 API 和采集服务的 `releases`、`backups`。各系统保留按修改时间排序的最近三个版本、当前版本及其直接回滚目标、容器引用的版本、一小时内变动的发布目录、近七天备份和保留版本明确引用的备份。`backups/raw-store` 持续保存在原位。脚本先核对数据盘 UUID，写入后逐项比对原件并复算 SHA-256，再取得两套发布锁复查引用和文件变化。

每个批次在 `/srv/birdieminio/birdie-release-archive/` 下独立保存。系统盘的 `/home/brand/.local/state/birdie-archive/` 保存同批次的台账和运行日志。`inventory.csv` 可按版本名或原路径检索，`inventory.json` 记录归档项和保留项，`complete.json` 记录释放前后的磁盘余量。查找版本关联的备份时，用备份原路径检索所有批次，备份和版本可能在不同日期归档。

下面以首批的一个 API 版本为例，先校验整批归档，再解包到独立目录。恢复到生产前，核对同批次的数据库、浏览器资料及原始响应清单，按台账恢复到空闲的原路径，然后沿用发布回滚流程。原 `.sha256` 文件可能记录绝对路径，在隔离目录校验时应将其中的摘要与恢复副本比较。

```bash
set -eu
umask 077
state=/home/brand/.local/state/birdie-archive
batch=20261227T205338
python3 "$state/archive_history.py" verify "$batch"
restore_dir=$(mktemp -d)
tar --acls --xattrs -xpf "/srv/birdieminio/birdie-release-archive/$batch/api/releases/20261220-ops-governance-tags-01.tar" -C "$restore_dir"
```

`python3 "$state/archive_history.py" plan` 可查看候选数和保留名单。手动分步执行时，`stage` 只写归档，`finish <批次号>` 校验后释放系统盘空间。若运行中断且批次下出现 `pending/`，先根据 `inventory.json` 对照原路径、暂存目录与归档，处理完暂存项再运行新批次。

## 本地二次开发

在仓库根目录运行 `uv sync --frozen`，按照项目 README 安装 Playwright 浏览器。运行 `uv run python -m uvicorn api.main:app --host 127.0.0.1 --port 8080` 启动 SQLite 开发环境及内嵌单 Worker。前端在 `webui` 下运行 `npm ci` 和 `npm run dev`，本地 Vite 同时代理 API 和任务 WebSocket。`npm run build` 生成 API 提供的静态资源。保存 Cookie 或代理地址时，通过环境变量 `MEDIACRAWLER_SESSION_KEY` 注入可持续复用的 Fernet 密钥。

[部署与运行架构图](../../docs/mediacrawler-architecture.html) · [可编辑图源](../../docs/mediacrawler-architecture.drawio)

## 浏览器版本发布与回滚

发布前安全暂停活动任务，核对数据库、原始响应和任务映射。激活脚本停止服务后备份整个账号浏览器目录、数据库与原始响应，校验压缩包及 SHA-256，保留旧镜像的独立回滚标签。浏览器兼容性检查使用 profile 备份的隔离副本，并关闭外部网络。

`profile-backup.txt` 记录与旧浏览器匹配的目录备份。激活失败时脚本关闭新服务，保留升级后的目录供排查，恢复原目录后启动旧镜像。手动回滚同样需要恢复匹配的 profile 备份。发布结束后由用户发起平台登录及真实采集。

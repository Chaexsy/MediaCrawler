# ECS 10.101.2.39 访问指南 · SSH、MySQL 与 MinIO

核验日期 2026-12-16 · 内网服务器 `10.101.2.39`

| 要做的事 | 连接入口 |
|---|---|
| 登录 ECS | `ssh` 连接 `brand@10.101.2.39`，端口 `22` |
| 本机使用 Navicat 或 DBeaver | 先打开下方 SSH 隧道，再连接 `127.0.0.1:13306` |
| Docker 服务访问 MySQL | 加入 `birdie-internal` 网络后连接 `birdie-mysql:3306` |
| 业务服务访问 MinIO | S3 API 使用 `http://10.101.2.39:9000` |
| 浏览器管理 MinIO | [打开控制台](http://10.101.2.39:9001/) |

## ECS 登录方式

服务器主机名为 `sigar-test39`。在能访问该内网的 Windows 电脑上打开 PowerShell。本机已配置 SSH 密钥，可直接运行以下命令。

```powershell
ssh -p 22 -o IdentitiesOnly=yes -i "$env:USERPROFILE\.ssh\birdie_ecs_ed25519" brand@10.101.2.39
```

使用密码登录时，执行 `ssh -p 22 brand@10.101.2.39`，按提示输入 SSH 密码。本机账号记录位于项目目录下的 `deploy/ecs-ssh.txt`。

| 服务器目录 | 用途 |
|---|---|
| `/opt/birdie-return-home/current` | BirdieReturnHome 当前发布版本 |
| `/home/brand/birdie-return-home-crawler/current` | 独立爬虫当前发布版本 |
| `/srv/birdieminio` | 群晖 iSCSI 存储挂载点 |

## MySQL 访问方式

MySQL `8.4.10` 运行在 `birdie-mysql` 容器中，字符集为 `utf8mb4`。ECS 的 `10.101.2.39:3306` 未对外开放。局域网电脑通过 SSH 隧道连接，`birdie-internal` 网络内的容器可直接使用 `birdie-mysql:3306`。

### 数据库与业务账号

| 业务 | 数据库名 | MySQL 用户名 | 服务器上的密码来源 |
|---|---|---|---|
| BirdieReturnHome 主系统 | `birdie_return_home` | `birdie` | `/opt/birdie-return-home/shared/.env` 中的 `MYSQL_PASSWORD` |
| 独立爬虫 | `media_crawler` | `mediacrawler` | `/home/brand/birdie-return-home-crawler/shared/mysql.env` 中的 `MYSQL_DB_PWD` |
| Birdie Showcase | `birdie_showcase` | `birdie_showcase` | `/opt/birdie-showcase/shared/.env` 中的 `MYSQL_PASSWORD` |

### 本机使用 Navicat 或 DBeaver

1. 在本机 PowerShell 运行以下整段命令。第一条 SSH 命令查询当前容器 IP，第二条建立仅本机可用的端口转发。容器重建后 IP 可能变化，重新运行整段即可。

```powershell
$key = "$env:USERPROFILE\.ssh\birdie_ecs_ed25519"
$dbIP = ssh -p 22 -o IdentitiesOnly=yes -i $key brand@10.101.2.39 "docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' birdie-mysql"
if ($LASTEXITCODE -ne 0 -or $dbIP -notmatch '^\d+\.\d+\.\d+\.\d+$') { throw '无法确定 MySQL 容器 IP' }
ssh -N -p 22 -o IdentitiesOnly=yes -o ExitOnForwardFailure=yes -o ServerAliveInterval=30 -i $key -L "127.0.0.1:13306:${dbIP}:3306" brand@10.101.2.39
```

2. 保持 PowerShell 窗口打开。在客户端新建普通 MySQL 连接，客户端内置 SSH 隧道选项保持关闭。

| 客户端字段 | 填写内容 |
|---|---|
| 主机 | `127.0.0.1` |
| 端口 | `13306` |
| 数据库 | 选择上表中的数据库名，例如 `media_crawler` |
| 用户名 | 对应的 MySQL 用户名，例如 `mediacrawler` |
| 密码 | 使用同一行指定的 MySQL 密码 |

3. 连接后可执行以下只读查询，核对数据库、账号和版本。使用完毕后，在 PowerShell 按 `Ctrl+C` 关闭隧道。

```sql
SELECT DATABASE(), CURRENT_USER(), VERSION();
```

### 登录 ECS 后使用命令行

在 SSH 会话中执行以下命令可进入爬虫库。按提示输入 `mediacrawler` 的数据库密码。访问其他库时，同时替换用户名和数据库名。

```bash
docker exec -it birdie-mysql mysql --protocol=TCP -h birdie-mysql -P 3306 -u mediacrawler -p media_crawler
```

## MinIO 访问方式

其他服务通过 **`http://10.101.2.39:9000`** 调用 S3 API。管理员通过 [MinIO 控制台](http://10.101.2.39:9001/) 管理账号、存储桶和授权。群晖 NAS 提供底层磁盘，业务服务只需连接 MinIO。

### 连接参数

| 使用场景 | 地址或参数 |
|---|---|
| 内网 S3 Endpoint URL | `http://10.101.2.39:9000` |
| 已加入 `birdie-internal` 网络的 Docker 容器 | `http://minio:9000` 或 `http://birdie-minio:9000` |
| 浏览器管理控制台 | [http://10.101.2.39:9001/](http://10.101.2.39:9001/) |
| 服务就绪检查 | [http://10.101.2.39:9000/minio/health/ready](http://10.101.2.39:9000/minio/health/ready) |
| 区域 Region | `us-east-1` |
| 内网 TLS / SSL | 关闭，`secure=false` |
| S3 兼容客户端 | 签名选择 `AWS Signature V4`，寻址方式选择 `Path-style` |

### 账号与密钥位置

| 用途 | 用户名或 Access Key ID | 存储桶 | 服务器上的密钥来源 |
|---|---|---|---|
| 控制台管理 | `birdie-admin` | 全局管理 | `/opt/birdie-return-home/shared/.env` 中的 `MINIO_ROOT_PASSWORD` |
| BirdieReturnHome 媒体服务 | `birdie-api` | `birdie-media` | `/opt/birdie-return-home/shared/.env` 中的 `MINIO_APP_SECRET_KEY` |
| Birdie Showcase | `birdie-showcase-ba3f13c1` | `birdie-showcase` | `/opt/birdie-showcase/shared/.env` 中的 `MINIO_SECRET_KEY` |

连接 S3 时，`Access Key ID` 和 `Secret Access Key` 必须取自同一行。由部署环境向应用注入对应密钥。控制台管理员账号仅用于管理操作。

`birdie-api` 的部署策略允许查询 `birdie-media` 的位置、列出对象，以及读取、写入和删除对象。只需读取文件的服务可使用单独的只读账号。使用独立存储桶的新业务应在控制台创建专用账号，并授权访问目标桶。

### 接入示例

以下示例适用于获准读写 `birdie-media` 的服务。部署时把 `MINIO_APP_SECRET_KEY` 映射到应用的 `MINIO_SECRET_KEY`。下方是 Docker Compose 服务定义中的 `environment` 片段，要求在启动前提供该变量。

```yaml
environment:
  MINIO_ENDPOINT: "10.101.2.39:9000"
  MINIO_ACCESS_KEY: "birdie-api"
  MINIO_SECRET_KEY: "${MINIO_APP_SECRET_KEY:?请配置 MINIO_APP_SECRET_KEY}"
  MINIO_BUCKET: "birdie-media"
  MINIO_REGION: "us-east-1"
  MINIO_SECURE: "false"
```

MinIO Python SDK 的 `endpoint` 使用主机名和端口。使用 Boto3 等要求 `endpoint_url` 的客户端时，填写包含 `http://` 的完整地址。

### Python 只读连通性检查

在已安装 `minio` 包并配置上述环境变量的服务内执行。成功时输出桶名和访问结果，即使桶为空也能验证列举权限。

```python
import os
from minio import Minio

client = Minio(
    os.environ["MINIO_ENDPOINT"],
    access_key=os.environ["MINIO_ACCESS_KEY"],
    secret_key=os.environ["MINIO_SECRET_KEY"],
    secure=os.environ["MINIO_SECURE"].lower() == "true",
    region=os.environ["MINIO_REGION"],
)
bucket = os.environ["MINIO_BUCKET"]
next(client.list_objects(bucket, recursive=True), None)
print(f"{bucket} 列举权限验证通过")
```

## 核验记录

- **ECS** 已用本机密钥登录，确认主机名为 `sigar-test39`，SSH 端口为 `22`。
- **MySQL** 三个业务容器分别使用各自账号执行只读查询，均返回对应库名和账号。本机通过 `127.0.0.1:13306` 收到 MySQL `8.4.10` 的握手响应。
- **MinIO** 控制台和就绪检查均返回 HTTP 200。两个业务账号已分别通过内网 IP 和 Docker 内部地址列出各自桶中的对象，并成功读取对象元数据。

# 校园版云主机部署

NeuroDaily Campus 在 Linux 主机上以 FastAPI 提供独立账号工作区，通过 Nginx 对校内用户提供 HTTPS。用户自行管理检索配置。日报、检索历史和优化对话按账号保存。邀请码另行建立只读会话。

以下命令以 Debian 或 Ubuntu 为例。将示例地址 `192.0.2.10` 替换为云主机分配给应用的访问地址。运行软件需要 Python 3.10 或更新版本，生产检索沙箱还需要 Bubblewrap 和系统的用户命名空间支持。

## 1. 安装程序和隔离运行账号

```bash
sudo apt-get update
sudo apt-get install -y python3 python3-venv nginx bubblewrap git curl
sudo useradd --system --user-group --no-create-home --shell /usr/sbin/nologin neurodaily-campus
sudo install -d -o neurodaily-campus -g neurodaily-campus -m 0700 /var/lib/neurodaily-campus
sudo install -d -o root -g root -m 0755 /opt/neurodaily-campus /etc/neurodaily-campus
sudo git clone https://github.com/Koalalive/NeuroDaily-Campus.git /opt/neurodaily-campus/current
cd /opt/neurodaily-campus/current
sudo python3 -m venv .venv
sudo .venv/bin/python -m pip install '.[topics]'
.venv/bin/python -c 'from neurodaily.topic_map import available; assert available()'
```

`[topics]` 包含主题景观依赖。已存在运行账号时，沿用该账号。Bubblewrap 需要在服务账号下可运行。

```bash
sudo -u neurodaily-campus bwrap --unshare-user --ro-bind / / -- /usr/bin/true
```

## 2. 接入校园模型

```bash
sudo install -d -o neurodaily-campus -g neurodaily-campus -m 0700 /var/lib/neurodaily-campus/secrets
sudo install -o neurodaily-campus -g neurodaily-campus -m 0600 /dev/null \
  /var/lib/neurodaily-campus/secrets/sjtu-api.key
sudoedit /var/lib/neurodaily-campus/secrets/sjtu-api.key
```

密钥文件只填实际的交大模型 API Key 一行。模型代理读取密钥，校园版通过 `NEURODAILY_SJTU_PROXY=1` 使用代理。独立的 OpenCode 助手将其模型基础地址指向 `http://127.0.0.1:18091/v1`。日报摘要、地理定位、主题标注、工作台和助手共用滚动 60 秒最多 20 次请求的队列。沙箱检索通过私有 Unix 套接字连接校园版转发器。

```bash
sudo install -m 0644 deploy/campus/neurodaily-model-proxy.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now neurodaily-model-proxy
curl -fsS http://127.0.0.1:18091/health
```

上游返回限流时，代理按 `Retry-After` 暂停发出新请求，并在等待预算内重试一次。超出 90 秒排队预算或队列满时返回 `503` 和 `Retry-After`。模型响应超时返回 `504`。代理只监听回环地址。独立运行基础检索时可在校园版环境文件中移除 `NEURODAILY_SJTU_PROXY`。

在校园主机上实时查看 60 秒窗口内的请求数、排队和执行中的请求，以及每次上游调用的模型、队列、状态码和耗时。

```bash
sudo install -m 0755 scripts/watch_model_proxy.py /usr/local/bin/neurodaily-model-watch
sudo neurodaily-model-watch
sudo neurodaily-model-watch --once --lines 20
```

实时模式在计数变化时更新，按 Ctrl+C 退出。日志只记录请求元数据，涵盖部署监控后的调用。

## 3. 建立 HTTPS 入口

准备访问地址对应的站点证书和私钥。只有 IP 时，证书的 SAN 需包含该 IP。若使用校园管理的私有 CA，受管设备通过校园分发的受信任渠道安装 CA 证书，CA 私钥由签发方保存。将站点证书和私钥放到代理配置指定的路径，私钥仅让 Nginx master 进程的管理账号读取。

```bash
sudo install -m 0640 deploy/campus/campus.env.example /etc/neurodaily-campus/campus.env
sudoedit /etc/neurodaily-campus/campus.env
sudo install -m 0644 deploy/campus/neurodaily-campus.service /etc/systemd/system/
sudo install -m 0644 deploy/campus/neurodaily-limits.conf /etc/nginx/conf.d/
sudo install -m 0644 deploy/campus/neurodaily-limit-server.inc /etc/nginx/snippets/
sudo install -m 0644 deploy/campus/neurodaily.nginx.conf.example /etc/nginx/sites-available/neurodaily
sudoedit /etc/nginx/sites-available/neurodaily
sudo ln -s /etc/nginx/sites-available/neurodaily /etc/nginx/sites-enabled/neurodaily
sudo nginx -t
sudo systemctl daemon-reload
sudo systemctl enable --now neurodaily-campus
sudo systemctl reload nginx
```

环境文件中的 `NEURODAILY_CAMPUS_ORIGIN` 与浏览器的完整 HTTPS 源一致，且没有尾部斜线。Nginx 将流量代理至 `127.0.0.1:8041`；云防火墙按计划的可访问网络开放 443，应用端口保持在回环地址。使用本地账号时部署即支持注册。需要切换 jAccount 时，先在学校平台获得应用凭据并登记 `/auth/callback`，再设置认证模式和客户端环境变量。

站点模板的 `error_page 497` 会把误用 `http://<站点 IP>:443` 的访问跳转到 HTTPS。将这行的 `192.0.2.10` 改成与站点证书和 `NEURODAILY_CAMPUS_ORIGIN` 一致的 IP，然后运行 `sudo nginx -t && sudo systemctl reload nginx`。使用私有 CA 的设备在跳转后仍需信任该 CA。

登录页提供公开的使用帮助。要开启公开示例日报，用示例账户在设置里为准备公开的研究预设生成邀请码，将邀请码填入服务器环境文件的 `NEURODAILY_CAMPUS_EXAMPLE_INVITE`，然后重启校园服务。示例入口沿用只读分享权限，从该预设的历史日报列表打开。示例账户撤销或更换邀请码后，原入口失效。发布新示例前更新环境值。

### 检索配置助手

使用 [独立助手服务](../deploy/campus/neurodaily-assistant-restricted.service)，为它创建独立系统账号
`neurodaily-assistant`，并用 `neurodaily-campus` 组共享 Unix 套接字访问权限。将仓库中的
`deploy/campus/assistant/` 完整安装到管理员所有的只读目录，保留 `skills/` 下两个校验脚本的相对路径。
示例服务使用 `/opt/neurodaily-assistant/current`。启动前，确保助手账号能读取该目录和校园版虚拟环境。
校验脚本的 SHA-256 固定在 `engine_app.py` 中，升级脚本时需要同步更新并复测。助手启动依赖 Linux bubblewrap
用户命名空间和既有模型代理。

校园版主服务设置 `NEURODAILY_ASSISTANT_SOCKET=/run/neurodaily-assistant/assistant.sock`。
浏览器经主服务的登录校验访问助手，Nginx 将 `/assistant/` 转发至主服务。升级自旧版时，
移除直连旧助手的 `/nd-stream/` 转发。草案保存在助手专属状态目录，正式检索配置仍由主服务
在用户点击应用后写入。

模型队列身份由主服务、助手和模型代理通过 systemd 同一份
`neurodaily-model-queue` 凭据确认。首次启用前，在私有的
`/etc/neurodaily-campus/model-queue.key` 生成至少 32 字节的随机值，并设为管理员独占读取。
三个服务通过 `LoadCredential` 读取凭据。这个值只用于本机队列授权，独立于交大 API Key。

Nginx 对登录、注册和共享链接兑换的 POST 请求分别应用来源地址和站点总量限制。共享出口较多的校园可以在 server 片段中临时启用 `limit_req_dry_run on;`，观察日志后再执行限流。保持应用端口仅监听回环，防火墙允许校园 HTTPS 和经核验的 SSH 管理路径。

## 4. 部署验收与更新

```bash
sudo systemctl status neurodaily-campus nginx
sudo journalctl -u neurodaily-campus -n 50 --no-pager
curl --cacert /path/to/trusted-ca.pem -I https://192.0.2.10/
ss -ltn
```

在设备上打开 HTTPS 页面后创建测试账号。首次进入设置时，默认选中北京时间 08:00 定时检索。保存后才开始调度。检查手动检索、运行历史、主题景观和检索配置优化工作台。启用 AI 地理定位后，新日报使用检索记录及公开元数据补全地点。相同定位证据可复用该账号最近 30 天的缓存，待定位的条目按输入长度分批，每批最多 16 条。代理排队超时后，缺少其他可用定位证据的条目保留待定位状态。

设置页和运行页显示排程状态、下次执行和上次结果。已接收的检索任务写入 SQLite，重启后沿用原任务编号和配置。已排入或已尝试的前一天定时任务可在北京时间 06:00 前补跑，且在当天计划到期前处理。取到执行槽后再次核对时限，超时的任务会记录原因。重试沿用同一份日报，每次尝试及其耗时分别显示在运行历史中。若增强阶段超时，已发布的基础日报会显示部分完成。

使用 RSS 作为唯一检索来源时，先添加新闻订阅或期刊 RSS 地址，再保存或预览。Crossref 可同时用于补充论文元数据。

先保存要分享的检索配置，再到「设置 → 日报共享」生成邀请码，点「复制链接」。邀请码绑定生成时已保存的主题名，访客可以阅读该主题的正式日报和历史。首份日报完成前，列表为空。切换到其他主题不会改变已发出的链接。不同研究方向请使用不同的主题名。访客无权修改反馈、设置或发起检索。

升级时，已绑定主题的邀请码继续有效。未绑定主题的旧邀请码需要重新生成，缺少主题标记的日报只对本人开放。轮换或撤销邀请码后，原链接和旧访客会话失效。公开示例使用的邀请如有变化，请同步更新环境文件。

在个人日报展开条目后，可以星标或标记不相关。工作台默认将近期反馈纳入试跑计划，可在「试跑选项 → 使用日报反馈」中关闭。切换学科后，仍可从自己的旧日报打开条目。工作台会显示日报所属学科和试跑使用的当前配置。较早已发布但缺少证据索引的日报可以重新建立索引。缺少原始诊断的来源会在日报中提示，检索表达式和来源诊断以当时的原始快照为准。

```bash
sudo -u neurodaily-campus /opt/neurodaily-campus/current/.venv/bin/python -m neurodaily.campus_evidence \
  --data-dir /var/lib/neurodaily-campus/data
```

早期版本生成的日报如缺少主题景观，可用已保存的研究地图记录补建。此操作在原日报中加入主题景观，无需重新检索或调用 AI 模型。

```bash
sudo -u neurodaily-campus env OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 \
  /opt/neurodaily-campus/current/.venv/bin/python -m neurodaily.campus_topics \
  --data-dir /var/lib/neurodaily-campus/data
```

更新前备份 `/var/lib/neurodaily-campus`，保留旧的代码与虚拟环境。将新版本安装在独立版本目录，完成验收后将服务指向新环境再重启。服务启动失败时切回旧版本。可使用隔离压测脚本评估新主机，见[压力测试](CAMPUS_LOAD_TEST.md)。

## 5. 本地账号密码管理

用户登录后可从控制台打开「修改密码」。忘记密码时，用户向管理员验证身份，由管理员通过私密渠道交付一次性重置码。管理员在服务主机上使用校园版账户签发重置码：

```bash
sudo -u neurodaily-campus /opt/neurodaily-campus/current/.venv/bin/python \
  -m neurodaily.campus_accounts --data-dir /var/lib/neurodaily-campus/data USERNAME
```

重置码 15 分钟内有效，签发新码会作废旧码。用户可从登录页进入「忘记密码」，输入用户名、重置码和新密码。修改或重置密码会注销该账号的所有设备。正常登录的会话最长有效 8 小时，可跨服务重启继续使用。

## 6. 加密备份与恢复

在管理设备上使用 OpenSSL 3 生成专用备份证书和私钥。只将证书发到云主机，私钥存放在独立的受保护位置。

```bash
umask 077
openssl req -x509 -newkey rsa:3072 -nodes -days 1825 -subj '/CN=NeuroDaily Campus Backup/' \
  -keyout backup-identity.pem -out backup-recipient.pem
```

将证书安装为 `/etc/neurodaily-campus/backup-recipient.pem`。创建 `/var/backups/neurodaily-campus`，限制为 root 和专用拉取组可访问。在 `/etc/neurodaily-campus/backup.env` 中设置 `NEURODAILY_BACKUP_PYTHON`，值为校园版虚拟环境的 Python 绝对路径。安装并启用 `deploy/campus/neurodaily-campus-backup.service` 和 `deploy/campus/neurodaily-campus-backup.timer`。可单独启动一次备份服务验证安装。服务器每天北京时间 02:30 留一份加密备份，保留最近 14 份。

备份包含账号、邀请码、配置、队列、历史和日报。SQLite 使用在线备份。备份会清除副本中的登录会话和密码重置码，恢复后用户重新登录。校方模型密钥与 TLS 私钥需要由各自管理方单独保管。独立管理设备可定时执行以下命令拉取加密副本，验证传输哈希并保留最近 30 份。

```bash
bash deploy/campus/pull-backups.sh campus-admin@example.test /path/to/private/archive
```

定期使用真实备份文件在新的私有目录中演练。恢复操作先验证加密包，再对每个 SQLite 数据库做完整性检查。

```bash
python -m neurodaily.campus_backup restore --archive /path/to/campus-backup.cms \
  --target /path/to/new-directory --recipient backup-recipient.pem --identity backup-identity.pem
```

将恢复目录交给隔离实例，验证旧账号、设置、任务和日报可用。生产恢复应先停止服务并保留原数据，使用已验收的恢复目录，重新挂载服务器模型凭据与 TLS 文件，再启动服务。

运行资料、生产账号数据库、用户报告、私钥和邀请码留在部署主机中。对外发布使用源码、通用示例配置及统计结果。

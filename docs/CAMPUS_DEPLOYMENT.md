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

密钥文件只填实际的交大模型 API Key 一行。校园版从该文件读取模型凭据，并统一调用交大的 `deepseek-chat`。模型队列按滚动 60 秒分配最多 20 个请求，用于摘要、地理定位、主题标注和试跑优化。沙箱检索通过私有 Unix 套接字连接模型网关，密钥保留在网关进程。暂时不接入模型时，可从环境配置里删去密钥文件变量，基础检索可以独立运行。

## 3. 建立 HTTPS 入口

准备访问地址对应的站点证书和私钥。只有 IP 时，证书的 SAN 需包含该 IP。若使用校园管理的私有 CA，受管设备通过校园分发的受信任渠道安装 CA 证书，CA 私钥由签发方保存。将站点证书和私钥放到代理配置指定的路径，私钥仅让 Nginx master 进程的管理账号读取。

```bash
sudo install -m 0640 deploy/campus/campus.env.example /etc/neurodaily-campus/campus.env
sudoedit /etc/neurodaily-campus/campus.env
sudo install -m 0644 deploy/campus/neurodaily-campus.service /etc/systemd/system/
sudo install -m 0644 deploy/campus/neurodaily.nginx.conf.example /etc/nginx/sites-available/neurodaily
sudoedit /etc/nginx/sites-available/neurodaily
sudo ln -s /etc/nginx/sites-available/neurodaily /etc/nginx/sites-enabled/neurodaily
sudo nginx -t
sudo systemctl daemon-reload
sudo systemctl enable --now neurodaily-campus
sudo systemctl reload nginx
```

环境文件中的 `NEURODAILY_CAMPUS_ORIGIN` 与浏览器的完整 HTTPS 源一致，且没有尾部斜线。Nginx 将流量代理至 `127.0.0.1:8041`；云防火墙按计划的可访问网络开放 443，应用端口保持在回环地址。使用本地账号时部署即支持注册。需要切换 jAccount 时，先在学校平台获得应用凭据并登记 `/auth/callback`，再设置认证模式和客户端环境变量。

## 4. 部署验收与更新

```bash
sudo systemctl status neurodaily-campus nginx
sudo journalctl -u neurodaily-campus -n 50 --no-pager
curl --cacert /path/to/trusted-ca.pem -I https://192.0.2.10/
ss -ltn
```

在设备上打开 HTTPS 页面后创建测试账号。首次进入设置时，默认选中北京时间 08:00 定时检索。保存后才开始调度。检查手动检索、运行历史、主题景观和检索配置优化工作台。启用 AI 地理定位后，新日报使用检索记录及公开元数据补全地点。

到「设置 → 日报共享」生成邀请码，再点「复制链接」。分享文案包含同一账号最新日报的直达链接、项目仓库和主页。校园网内的访客打开链接即可阅读，也可在首页手动输入邀请码查看报告列表。访客不能读取检索配置或发起检索。生成新邀请码会废弃旧码，撤销会一并结束对应的访客访问。

早期版本生成的日报如缺少主题景观，可用已保存的研究地图记录补建。此操作在原日报中加入主题景观，无需重新检索或调用 AI 模型。

```bash
sudo -u neurodaily-campus env OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 \
  /opt/neurodaily-campus/current/.venv/bin/python -m neurodaily.campus_topics \
  --data-dir /var/lib/neurodaily-campus/data
```

更新前备份 `/var/lib/neurodaily-campus`，保留旧的代码与虚拟环境。将新版本安装在独立版本目录，完成验收后将服务指向新环境再重启。服务启动失败时切回旧版本。可使用隔离压测脚本评估新主机，见[压力测试](CAMPUS_LOAD_TEST.md)。

运行资料、生产账号数据库、用户报告、私钥和邀请码留在部署主机中。对外发布使用源码、通用示例配置及统计结果。

# NeuroDaily-Campus · 神通寰宇校园版

NeuroDaily 的多账号校园部署。研究者可以为自己的学科配置检索来源，定时生成论文、试验、新闻、产业和会议日报，并用只读邀请码向同学共享日报。

- 使用桌面版同款设置、运行历史、研究地图、主题景观与检索配置优化工作台。
- 校园账号的配置、对话和日报分别保存。只读邀请码绑定生成时已保存的检索主题，可轮换和撤销。
- 检索配置优化工作台默认读取日报反馈。用户可以预览差异、确认应用草案，并从版本历史恢复检索配置。
- 新账号首次保存配置后，默认每天北京时间 08:00 检索，AI 地理定位默认开启。
- 提供交大模型网关接入、按额度排队，以及 Bubblewrap 检索沙箱。

## 本机试跑

需要 Python 3.10 或更新版本。

```bash
git clone https://github.com/Koalalive/NeuroDaily-Campus.git
cd NeuroDaily-Campus
python3 -m venv .venv
.venv/bin/python -m pip install '.[topics]'
NEURODAILY_CAMPUS_AUTH=local NEURODAILY_CAMPUS_ORIGIN=http://127.0.0.1:18041 \
  .venv/bin/neurodaily campus --port 18041 --data-dir ./output/campus-local
```

在同一台设备打开 `http://127.0.0.1:18041`，注册测试账号并保存设置。校内多人环境请使用 Linux 部署说明。

## 文档与测试

- [校园版部署状态与验收记录](docs/CAMPUS_STATUS.md)
- [云主机部署、HTTPS 与模型配置](docs/CAMPUS_DEPLOYMENT.md)
- [技术架构、账号隔离与接口](docs/CAMPUS_ARCHITECTURE.md)
- [优化计划、条目反馈与检索配置版本](docs/SEARCH_OPTIMIZATION.md)
- [压力测试方法和复现命令](docs/CAMPUS_LOAD_TEST.md)
- [压力测试脚本](scripts/campus_load_test.py)
- [校园版 systemd 与 Nginx 示例](deploy/campus/)
- [原 NeuroDaily 项目](https://github.com/Koalalive/NeuroDaily)

```bash
.venv/bin/python -m pip install '.[test,mcp,topics]'
bash scripts/test_all.sh
```

浏览器验收可在本机 Chrome 和 Node.js 环境中单独执行。以下命令将 Playwright 安装在临时目录中。脚本只启动回环服务，在临时目录注册测试账号，退出后清除测试数据。它会核对设置保存、只读分享和撤销、会话输入隔离、版本读取重试及配置恢复。

```bash
tools_dir=$(mktemp -d)
npm install --prefix "$tools_dir" --no-save --ignore-scripts playwright-core@1.58.2
NODE_PATH="$tools_dir/node_modules" .venv/bin/python scripts/campus_browser_smoke.py
```

提交前可运行 `.venv/bin/python scripts/check_secrets.py --staged` 检查 Git 暂存内容。旧版未绑定主题的邀请码升级后需在设置中重新生成，详细说明见[部署验收](docs/CAMPUS_DEPLOYMENT.md)。

原项目的定时日报及发行流程保留在 [上游工作流示例](deploy/upstream-workflows/)。

## 许可证

源代码沿用 NeuroDaily 的 [Apache License 2.0](LICENSE)。第三方作者和数据来源见 [NOTICE](NOTICE) 及对应目录内的许可证。

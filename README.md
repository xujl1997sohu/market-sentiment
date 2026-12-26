# 市场短期情绪指标

沪深 A 股市场短期情绪指标看板：全市场站上 20 日均线比例、成交额 Top5% 集中度、微盘温度计（最小市值 100 股市值中位数）、微盘站上 20 日均线比例。

纯静态页面，数据完全在云端自动更新，不依赖任何本地电脑。

## 架构

- `index.html`：页面（读取 `data/sentiment.js`，Plotly 由 CDN 加载）
- `scripts/update_data.py`：数据抓取与指标计算（仅 Python 标准库）
- `data/sentiment.js` / `data/sentiment.json`：页面展示用的指标序列（每个交易日由云端任务覆盖提交）
- `data/history.db.gz`（GitHub Release 资产 `data-store`）：全量历史日线数据库，存放在云端 Release；Actions 每次运行时下载、增量更新、再上传覆盖
- `.github/workflows/update.yml`：每个交易日（北京时间周一至周五 16:10）自动运行：
  1. 从 Release 恢复 `history.db`（首次没有时自动全量回补）
  2. 抓取新浪全 A 快照更新当日数据并重算指标
  3. 将新的 `data/sentiment.*` 提交回仓库
  4. 覆盖更新 Release 中的历史库
  5. 部署到 GitHub Pages

## 数据源

- 全 A 快照（名称/收盘/成交额/总市值）：新浪财经行情列表
- 历史日线（前复权）：腾讯证券日 K 接口

## 国内加速（腾讯云 EdgeOne Makers，原 EdgeOne Pages）

仓库已内置 `package.json` 与 `scripts/build_site.js`，可直接在 EdgeOne 控制台导入本仓库，无需改代码：

- 控制台：https://console.cloud.tencent.com/edgeone/pages → 创建项目 → 导入 Git 仓库 → GitHub 授权并选择本仓库
- 生产分支：`main`
- 框架预设：`Other`（或其他均可）
- 根目录：`./`
- 安装命令：`npm install`（无依赖，秒过）
- 构建命令：`npm run build`
- 输出目录：`dist`
- 加速区域：要选「中国大陆可用区」或「全球可用区」需绑定**已备案**的自定义域名；没有备案域名请选「全球可用区（不含中国大陆）」（绑定未备案自定义域名也可用，但走境外节点）

说明：EdgeOne 默认的 `*.edgeone.site` 域名只是 3 小时有效的预览链接，长期访问需在「项目设置 → 域名管理」绑定自定义域名。接入后，`main` 每次推送（包括每个交易日 16:10 云端更新提交的数据）都会自动重新构建部署。

## 本地运行（可选）

```bash
python scripts/update_data.py --backfill   # 首次回补全部历史（约 10 分钟）
python scripts/update_data.py              # 每日增量更新
python scripts/update_data.py --rebuild    # 不联网，仅重算指标
```

运行状态见仓库内 `data/status.json`（每次云端运行后更新，含最近日志尾部）。

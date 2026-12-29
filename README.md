# 市场短期情绪指标

沪深 A 股市场短期情绪指标看板：全市场站上 20 日均线比例、成交额 Top5% 集中度、微盘温度计（最小市值 100 股市值中位数）、微盘站上 20 日均线比例。

纯静态页面，数据完全在云端自动更新，不依赖任何本地电脑。

## 架构

- `index.html`：页面（读取 `data/sentiment.js`，Plotly 由 CDN 加载）
- `scripts/update_data.py`：数据抓取与指标计算（仅 Python 标准库）
- `data/sentiment.js` / `data/sentiment.json`：页面展示用的指标序列（每个交易日由云端任务覆盖提交）
- `data/history.db.gz`（GitHub Release 资产 `data-store`）：全量历史日线数据库，存放在云端 Release；Actions 每次运行时下载、增量更新、再上传覆盖
- **历史库滚动裁剪**：每次运行只保留最近 `KEEP_TRADING_DAYS = 1100` 个交易日的日线（大于页面最长 1000 日窗口 + 均线预热余量），更早的数据自动删除，库体积稳定在约 216 MiB（gz 约 75 MiB）不再增长；可用 `--keep-days 0` 关闭裁剪
- `.github/workflows/update.yml`：每个交易日（北京时间周一至周五 17:10）自动运行：
  1. 从 Release 恢复 `history.db`（首次没有时自动全量回补）
  2. 抓取新浪全 A 快照更新当日数据并重算指标
  3. 将新的 `data/sentiment.*` 提交回仓库
  4. 覆盖更新 Release 中的历史库
  5. 部署到 GitHub Pages

## 数据源

- 全 A 快照（名称/收盘/成交额/总市值）：新浪财经行情列表
- 历史日线（前复权）：腾讯证券日 K 接口
- 指数日线（创业板指 399006 / 中证红利 000922 / 科创50 000688）：腾讯证券日 K 接口，单独存在 `index_bars` 表，**不随股票日线滚动裁剪**。首次（库内还没有完整历史）才全量回抓 `INDEX_START = 2012-01-01` 起的数据；之后每个交易日只做**增量**：从库内最后一个交易日开始抓 1 次请求（3 只指数各 1 根，耗时约 1 秒），重叠最后 1 天做覆盖修正。页面「创业板指 / 中证红利」相对走势图固定自 2012-01-01 起，并画出 0.70 / 0.30 两条参考警戒虚线（`CYB_RED_THRESHOLDS`，输出到数据文件 `cyb_red_lines`）；「科创50 / 中证红利」仍取近 1000 个交易日

## 本地运行（可选）

```bash
python scripts/update_data.py --backfill   # 首次回补全部历史（约 10 分钟）
python scripts/update_data.py              # 每日增量更新
python scripts/update_data.py --rebuild    # 不联网，仅重算指标
```

运行状态见仓库内 `data/status.json`（每次云端运行后更新，含最近日志尾部）。

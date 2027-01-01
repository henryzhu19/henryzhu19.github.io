# henryzhu19.github.io

个人技术博客：[https://henryzhu19.github.io/](https://henryzhu19.github.io/)

基于 **Hugo (extended) + PaperMod** 主题，GitHub Actions 构建并部署到 GitHub Pages。内容是从本地各源码工作区整理的源码学习笔记（MySQL / InnoDB、Kafka、Netty、JVM、Spring、Redis、Flink CDC、SeaTunnel、CDC、BookKeeper、ZooKeeper、算法），共 40 篇，约 340 张 Mermaid 图。

## 目录结构

| 路径 | 说明 |
| --- | --- |
| `content/posts/<topic>/` | 由同步脚本生成的文章，**不要直接手改**（改源文档后重新同步） |
| `scripts/sync_docs.py` | 同步脚本：清单 `MANIFEST` 定义每篇源文档 → 分类 / slug / 标签 / 系列 / 资源 |
| `scripts/publish.ps1` | 一键同步 + 提交 + 推送（有变更才提交） |
| `scripts/install-task.ps1` | 注册 Windows 每日定时任务运行 `publish.ps1` |
| `hugo.toml` | 站点配置（菜单、搜索、taxonomies 等） |
| `layouts/home.html` | 主页模板（HomeInfo → 目录栏 → 文章列表） |
| `layouts/_partials/home_directory.html` | 主页目录栏：按分类 → 系列分组展示全部文章，按 front matter `order` 排序 |
| `layouts/_markup/render-codeblock-mermaid.html` | 将 ```` ```mermaid ```` 代码块渲染为 Mermaid 图 |
| `layouts/_partials/extend_head.html` | 按页面按需注入 Mermaid / KaTeX 脚本 |
| `static/js/mermaid-init.js` | Mermaid 初始化与明暗主题切换重绘 |
| `assets/css/extended/custom.css` | 宽版心、Mermaid / 表格 / 公式样式定制 |
| `static/vendor/` | 本地化的 mermaid.min.js 与 KaTeX 资源（不依赖 CDN） |
| `static/images/` | 同步脚本复制的文章配图 |
| `themes/PaperMod` | 主题（git submodule，勿直接修改） |
| `.github/workflows/deploy.yml` | 部署流水线 |

## 同步文档

```bash
python scripts/sync_docs.py
```

脚本会读取 `D:\` 下各工作区的源文档（可用环境变量 `DOCS_ROOT` 覆盖），并：

1. 取首个 `# ` 标题作为文章标题，生成 front matter（日期取源文件修改时间，`order` 取脚本内 `ORDER` 表，用于主页目录栏的分组排序）；
2. 把指向其他已发布文档的相对 / `file:///` 链接改写为站内 URL；
3. 把本地图片路径改写为 `/images/...` 并复制资源到 `static/images/`；
4. 输出到 `content/posts/<section>/<slug>.md`，并清理上一次生成的旧文件。

**新增/调整文章**：在 `scripts/sync_docs.py` 的 `MANIFEST` 里加一条记录即可
（`src` 源路径、`section` 目录、`slug`、`category`、`tags`、可选 `series` 与 `assets`）。

## 本地预览

需要 Hugo extended ≥ 0.158（本机已放一份在 `.tools/hugo/hugo.exe`，未入库）：

```bash
.tools/hugo/hugo.exe server --bind 127.0.0.1 --port 1313 --disableFastRender
# 或已安装 hugo 时：
hugo server -D
```

## 部署

`.github/workflows/deploy.yml` 在以下时机构建并发布到 GitHub Pages：

- `master` 分支有 push 时自动部署；
- 每天 UTC 20:00（北京时间 04:00）定时重建部署；
- 在 Actions 页面手动 `workflow_dispatch`。

仓库 Settings → Pages → Source 为 **GitHub Actions**（已生效）。`origin` 使用 SSH 密钥（`~/.ssh/id_ed25519`）推送，无需交互登录。

## 本地定时同步（可选）

若希望每天自动把工作区最新文档同步并推送上线：

```powershell
powershell -ExecutionPolicy Bypass -File scripts\install-task.ps1 -Time 22:30
# 取消：schtasks /Delete /TN HugoBlogSync /F
```

定时任务只执行 `publish.ps1`：同步 → 有变化才 `git commit` 并 `git push`，随后由 GitHub Actions 完成部署。

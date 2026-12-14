# Codex Pocket (ChatGPT Pocket)

[English](#english) | [中文](#中文)

---

## 中文

**Codex Pocket** 是一个轻量级移动端 Web 远程控制台，让你随时在手机浏览器里远程操控本机运行的 **ChatGPT / Codex CLI（App Server）**，像用原生聊天 App 一样查看实时执行进度、审批权限、切换模型与新建会话。

### 核心特性

- **原生 JSON-RPC 2.0 桥接**：直连本机 ChatGPT.app 内置或全局安装的 `codex app-server`，实时同步会话历史、流式输出与工具调用过程
- **移动端完整操控**：
  - 浏览历史会话、按「执行中 / 全部」筛选、一键切换会话
  - 手机端**新建会话**（内置远程目录浏览器 + 读取电脑端真实模型列表）
  - 实时切换模型与推理档位（Low / Medium / High / XHigh / Max）
  - 权限模式切换（`Ask` / `Auto` / `Full`）与**跨会话审批弹窗**（命令执行、文件修改、工具提问，支持跳转源会话）
  - **持久化消息队列**：会话运行中继续发消息自动排队，刷新页面或重启服务不丢失
  - **一键消息复制**：用户消息、AI 回复及代码块均支持一键复制
- **实用工具箱**：查看工作区文档/产物、Git Diff 变更预览、防休眠开关（macOS `caffeinate`）、Token 用量统计、完成/审批推送通知（Bark / 飞书 / 企微 Webhook）
- **多套精美皮肤**：默认 ChatGPT Emerald Bot、纯黑 OLED、纯净日间、Windows XP 经典、哆啦A梦口袋，支持炫动输入光环

### 快速开始

#### 1. 环境要求

- Node.js 18+
- 已安装并登录本机 **ChatGPT 桌面端**（内置 `codex-cli`）或全局 `codex` CLI（支持 `app-server`）

#### 2. 安装依赖与配置

```bash
git clone https://github.com/ftfx2021/chatgpt-pocket.git
cd chatgpt-pocket
npm install
cp config.example.json config.json
```

编辑 `config.json` 修改访问密码（`password`）与监听端口（默认 `3564`）：

```json
{
  "port": 3564,
  "host": "127.0.0.1",
  "password": "your-strong-password",
  "publicUrl": "https://your-domain.com/codex/",
  "authSecret": ""
}
```

#### 3. 启动服务

```bash
npm start
```

本地访问 `http://127.0.0.1:3564/`。如需公网手机访问，建议配合 SSH 反向隧道 + Nginx HTTPS 反向代理（或 Tailscale / Cloudflare Tunnel）。

---

## English

**Codex Pocket** is a lightweight mobile-first web cockpit for remotely controlling your local **ChatGPT / Codex CLI (App Server)** from any phone browser.

### Features

- **Native JSON-RPC 2.0 Bridge**: Connects directly to `codex app-server` (bundled in ChatGPT.app or installed globally) for real-time streaming output, session history, and tool execution traces.
- **Full Mobile Control**:
  - Browse and filter sessions (All / Running), quick one-thumb session switching
  - **Create New Sessions** from mobile with remote folder picker and live model discovery
  - Live **Model & Reasoning Effort** switching (`Low` / `Medium` / `High` / `XHigh` / `Max`)
  - **Permission Presets** (`Ask` / `Auto` / `Full`) and **cross-session approval popups** (command execution, file edits, user input prompts)
  - **Persistent Message Queue**: Queue follow-up prompts while Codex is busy without losing them on refresh or restart
  - **One-Tap Copy**: Copy user messages, assistant Markdown replies, and code blocks
- **Built-in Utilities**: Workspace document viewer, Git diff inspector, macOS `caffeinate` sleep guard, usage panel, and push notifications (Bark / Feishu / WeCom webhooks).
- **Custom Themes**: Default Emerald Bot, Pure OLED Dark, Clean Light, Windows XP Luna, and Doraemon Pocket.

### Quick Start

```bash
git clone https://github.com/ftfx2021/chatgpt-pocket.git
cd chatgpt-pocket
npm install
cp config.example.json config.json
# Edit config.json to set your password
npm start
```

Open `http://127.0.0.1:3564/` locally, or expose it securely over HTTPS via SSH reverse tunnel + Nginx, Tailscale, or Cloudflare Tunnel.

### License

MIT

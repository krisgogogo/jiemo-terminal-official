# 芥末交易终端 · 正式版

多账户交易所交易终端（Node.js 后端 + 静态前端），来源为资料库中的《芥末交易终端-部署指南》与「芥末交易终端-正式版部署包」。

> **安全须知（务必先读）**
>
> 本仓库仅包含正式版**程序代码**，不含任何真实凭证、密钥或账本数据。
> 正式版具备真实 Binance 账户绑定与实盘下单能力，**请勿将含凭证的完整部署包公开或部署到公网**；
> 如需对外分享，请使用演示版，或在沙盒模式下启动（`ATLAS_TEST_MODE=1`）。

## 目录结构

| 路径 | 说明 |
| --- | --- |
| `work/server.js` | Node.js 后端服务，含账户管理、行情与下单逻辑 |
| `outputs/index.html` | 前端单页应用 |
| `outputs/lucide.min.js` | 图标库 |
| `work/binance-symbols-cache.json` | 交易对缓存 |
| `work/showcase-accounts.json` | 展示账户数据（非真实凭证） |
| `start-official.bat` | Windows 启动脚本（端口 8788） |
| `start-official.command` | macOS 启动脚本（端口 8788） |

## 不包含的文件（需从本机安全恢复）

以下文件含真实加密凭证与运行状态，**已按安全要求从仓库中排除**，并写入 `.gitignore`：

- `work/credentials-master.key` — 主签名/加密密钥
- `work/admin-credentials.json` — 管理员登录凭证
- `work/bound-accounts.enc.json` — 加密的真实交易所 API 凭证
- `work/runtime-state.json` — 本机账本与运行状态

恢复方式：从你本机保留的正式版部署包或资料库中的「芥末交易终端-正式版部署包」中，将上述文件**仅拷贝到你信任的本机运行目录**；不要提交到 Git，也不要通过聊天工具转发。

注意事项：

- `credentials-master.key` 必须与当前使用的保持一致，否则已有会话失效、加密账户无法解开；不要删除或重新生成。
- 实盘通道绑定出口 IP 白名单，换机器或换网络后需在交易所 API 管理里重新配置出口 IP。
- 若 `admin-credentials.json` 缺失，服务端会回退到默认管理员账号 `admin` / `admin123`，首次启动后请及时配置凭证。

## 启动

环境要求：Node.js（建议 22.19.0 及以上，以 `package-lock.json` 中 `undici` 的要求为准）。

```bash
npm install --omit=dev
PORT=8788 node work/server.js
```

- Windows：双击 `start-official.bat`（首次运行自动安装依赖）
- macOS：先执行 `chmod +x start-official.command`，再双击启动
- 启动后访问 `http://localhost:8788`

演示版端口为 8787，正式版端口为 8788，两者可同时运行，数据各自独立。

## 沙盒模式

若需临时开放访问但不涉及真实资金，可用沙盒模式启动：

```bash
ATLAS_TEST_MODE=1 PORT=8788 node work/server.js
```

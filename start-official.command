#!/bin/bash
# 芥末交易终端 · 正式版 macOS 启动脚本
# 用法:双击本文件即可启动;首次运行会自动安装依赖

cd "$(dirname "$0")" || exit 1

echo "================================================"
echo "  芥末交易终端 · 正式版"
echo "================================================"

# 检查 Node.js
if ! command -v node >/dev/null 2>&1; then
  echo ""
  echo "  [错误] 未检测到 Node.js"
  echo "  请先安装 Node.js 20 或更高版本: https://nodejs.org (选 LTS)"
  echo "  安装后重新双击本文件即可。"
  echo ""
  read -r -p "按回车键退出..." _unused
  exit 1
fi

echo "  Node.js 版本: $(node -v)"

# 首次运行安装依赖(仅 undici 一个包)
if [ ! -d node_modules ]; then
  echo "  首次运行,正在安装依赖(需要联网,约几秒)..."
  npm install --omit=dev
  if [ $? -ne 0 ]; then
    echo "  [错误] 依赖安装失败,请检查网络后重试。"
    read -r -p "按回车键退出..." _unused
    exit 1
  fi
fi

# 正式版端口 8788(与演示版 8787 错开,可同时运行)
export PORT=8788
echo ""
echo "  正在启动... 启动后浏览器访问:"
echo "  >>> http://localhost:8788"
echo "  >>> 局域网内其他设备: http://本机IP:8788"
echo ""
echo ""
echo "  [安全提醒] 本版含真实 Binance 账户绑定(bound-accounts.enc.json)。"
echo "  如需公网开放给他人,建议改用演示版,或开启沙盒模式:"
echo "  ATLAS_TEST_MODE=1 node work/server.js"
echo ""
echo "  关闭服务: 在本窗口按 Ctrl + C"
echo "================================================"
echo ""

node work/server.js

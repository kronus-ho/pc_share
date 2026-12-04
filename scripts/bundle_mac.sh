#!/usr/bin/env bash
# 在 Mac 上编译并打包成 PCShare.app（Apple Silicon）。
# 用法：./scripts/bundle_mac.sh
set -euo pipefail
cd "$(dirname "$0")/.."

TARGET=aarch64-apple-darwin
rustup target add "$TARGET" >/dev/null
cargo build --release --target "$TARGET"

APP=target/PCShare.app
VERSION=$(grep -m1 '^version' Cargo.toml | cut -d '"' -f2)
rm -rf "$APP"
mkdir -p "$APP/Contents/MacOS"
cp "target/$TARGET/release/pc_share" "$APP/Contents/MacOS/PCShare"

# NSLocalNetworkUsageDescription / NSBonjourServices：macOS 15 起访问局域网必须声明。
cat > "$APP/Contents/Info.plist" <<EOF
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>CFBundleName</key><string>PCShare</string>
  <key>CFBundleDisplayName</key><string>PC Share</string>
  <key>CFBundleIdentifier</key><string>com.pcshare.PCShare</string>
  <key>CFBundleExecutable</key><string>PCShare</string>
  <key>CFBundlePackageType</key><string>APPL</string>
  <key>CFBundleShortVersionString</key><string>${VERSION}</string>
  <key>CFBundleVersion</key><string>${VERSION}</string>
  <key>LSMinimumSystemVersion</key><string>11.0</string>
  <key>NSHighResolutionCapable</key><true/>
  <key>NSAppSleepDisabled</key><true/>
  <key>NSLocalNetworkUsageDescription</key><string>用于在局域网内发现其他电脑并同步剪贴板。</string>
  <key>NSBonjourServices</key><array><string>_pcshare._tcp</string></array>
</dict>
</plist>
EOF

# 本地临时签名（ad-hoc），否则 Apple Silicon 上可能无法启动。
codesign --force --deep --sign - "$APP"
echo "已生成 $APP"

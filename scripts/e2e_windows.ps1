# 本机端到端测试：两个实例（A 复制、B 粘贴），通过资源管理器 Ctrl+V 粘贴虚拟文件。
# 用法：powershell -ExecutionPolicy Bypass -File scripts\e2e_windows.ps1
# 前提：已 cargo build；%TEMP%\pcs_e2e 下已有互相信任的 cfgA / cfgB 配置和 src 测试数据。
$ErrorActionPreference = "Stop"
$t = "$env:TEMP\pcs_e2e"
$exe = if ($env:PCSHARE_EXE) { $env:PCSHARE_EXE } else { Join-Path $PSScriptRoot "..\target\debug\pc_share.exe" }
Remove-Item "$t\dest" -Recurse -Force -ErrorAction SilentlyContinue
New-Item -ItemType Directory "$t\dest" | Out-Null

$env:RUST_LOG = "pc_share=debug,warn"
$env:PCSHARE_CONFIG_DIR = "$t\cfgA"
$pa = Start-Process $exe -PassThru -RedirectStandardError "$t\a.log"
Start-Sleep 1
$env:PCSHARE_CONFIG_DIR = "$t\cfgB"; $env:PCSHARE_NO_WATCH = "1"
$pb = Start-Process $exe -PassThru -RedirectStandardError "$t\b.log"
Remove-Item Env:PCSHARE_CONFIG_DIR, Env:PCSHARE_NO_WATCH, Env:RUST_LOG

try {
    $deadline = (Get-Date).AddSeconds(20)
    while (-not (Select-String -Path "$t\b.log" -Pattern "已连接 TestA" -Quiet -Encoding UTF8)) {
        if ((Get-Date) -gt $deadline) { throw "两个实例没有连上" }
        Start-Sleep -Milliseconds 300
    }
    Write-Host "已连接"

    Set-Clipboard -Path "$t\src\测试目录", "$t\src\single.txt"
    $deadline = (Get-Date).AddSeconds(10)
    while (-not (Select-String -Path "$t\b.log" -Pattern "TestA 复制了" -Quiet -Encoding UTF8)) {
        if ((Get-Date) -gt $deadline) { throw "B 没有收到通告" }
        Start-Sleep -Milliseconds 200
    }
    $reqs = (Select-String -Path "$t\a.log" -Pattern "的请求" -Encoding UTF8).Count
    Write-Host "已通告；此时 A 收到的请求数 = $reqs（应为 0）"

    # 打开资源管理器窗口并发送 Ctrl+V
    Add-Type -TypeDefinition @"
using System; using System.Runtime.InteropServices;
public static class Fg {
    [DllImport("user32.dll")] public static extern bool SetForegroundWindow(IntPtr h);
    [DllImport("user32.dll")] public static extern bool ShowWindow(IntPtr h, int cmd);
    [DllImport("user32.dll")] public static extern void keybd_event(byte vk, byte scan, uint flags, UIntPtr extra);
    public static void Activate(IntPtr h) {
        keybd_event(0x12, 0, 0, UIntPtr.Zero); keybd_event(0x12, 0, 2, UIntPtr.Zero); // Alt，解除前台锁
        ShowWindow(h, 9); SetForegroundWindow(h);
    }
}
"@
    Start-Process explorer.exe "$t\dest"
    $shell = New-Object -ComObject Shell.Application
    $win = $null
    $deadline = (Get-Date).AddSeconds(15)
    while (-not $win) {
        if ((Get-Date) -gt $deadline) { throw "找不到资源管理器窗口" }
        Start-Sleep -Milliseconds 300
        $win = @($shell.Windows()) | Where-Object { try { $_.Document.Folder.Self.Path -eq "$t\dest" } catch { $false } } | Select-Object -First 1
    }
    [Fg]::Activate([IntPtr]$win.HWND)
    Start-Sleep -Milliseconds 800
    $ws = New-Object -ComObject WScript.Shell
    $sw = [Diagnostics.Stopwatch]::StartNew()
    $ws.SendKeys("^v")

    $expected = (Get-Item "$t\src\测试目录\big.bin").Length
    while ($sw.Elapsed.TotalSeconds -lt 90) {
        $big = Get-Item "$t\dest\测试目录\big.bin" -ErrorAction SilentlyContinue
        if ($big -and $big.Length -eq $expected -and (Test-Path "$t\dest\single.txt")) { break }
        Start-Sleep -Milliseconds 200
    }
    Start-Sleep 2
    Write-Host ("粘贴耗时 {0:N1} 秒" -f $sw.Elapsed.TotalSeconds)

    $ok = $true
    foreach ($rel in "测试目录\big.bin", "测试目录\子目录\你好.txt", "测试目录\子目录\empty.dat", "single.txt") {
        $a = Get-FileHash "$t\src\$rel" -ErrorAction SilentlyContinue
        $b = Get-FileHash "$t\dest\$rel" -ErrorAction SilentlyContinue
        $same = $a -and $b -and $a.Hash -eq $b.Hash
        if (-not $same) { $ok = $false }
        Write-Host ("{0,-28} {1}" -f $rel, $(if ($same) { "一致" } else { "不一致/缺失" }))
    }
    $emptyDir = Test-Path "$t\dest\测试目录\子目录\空目录" -PathType Container
    Write-Host "空目录存在: $emptyDir"
    if ($ok -and $emptyDir) { Write-Host "结果: 通过" } else { Write-Host "结果: 失败" }
}
finally {
    Stop-Process -Id $pa.Id, $pb.Id -Force -ErrorAction SilentlyContinue
    if ($win) { try { $win.Quit() } catch {} }
}

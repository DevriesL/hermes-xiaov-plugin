# Hermes XiaoV Plugin

这个插件把 vivo PC 套件 / VClaw 里已经存在的 XiaoV OpenClaw channel 迁移到本机 Hermes agent。迁移完成后，手机端仍然走 XiaoV channel，但消息会进入 Hermes gateway，并由 Hermes agent 回复。

插件不会修改 PC 套件，也不需要把 Hermes agent 嵌进 PC 套件。它复用 PC 套件已经生成的 XiaoV channel 配置、登录态和设备标识，然后用 Hermes 的 platform adapter 连接 vivo XiaoV WebSocket。

## 适用场景

- 你已经在电脑上安装并登录 vivo PC 套件 / VClaw。
- PC 套件里的 XiaoV / OpenClaw channel 已经至少成功在线过一次。
- 你本机已经安装 Hermes agent，例如 `~/.hermes/hermes-agent`。
- 你希望手机上发给 XiaoV channel 的消息由 Hermes agent 处理。

## 迁移流程

### 1. 先让 PC 套件生成 channel 配置

打开 PC 套件并登录 vivo 账号，确认 XiaoV / OpenClaw channel 在 PC 套件里至少成功连接过一次。插件优先从这些本地文件读取 token、openid、agent id、device id 和运行时注册信息。

macOS 默认路径：

```text
~/Library/Application Support/VClaw/.openclaw/openclaw.json
~/Library/Application Support/VClaw/settings.json
~/Library/Application Support/VClaw/VClaw-device-identity.json
~/Library/Application Support/VClaw/.openclaw/identity/device.json
~/Library/Application Support/VClaw/.openclaw/devices/paired.json
~/Library/Application Support/pcsuite/log/VClaw/claw/
```

Windows 默认会探测：

```text
%APPDATA%\VClaw
%LOCALAPPDATA%\VClaw
%LOCALAPPDATA%\pcsuite
%APPDATA%\pcsuite
%LOCALAPPDATA%\vivo\pcsuite
%APPDATA%\vivo\pcsuite
```

如果 PC 套件安装在非默认位置，可以用后面的 `extra` 或环境变量显式指定路径。

### 2. 安装插件到 Hermes

在 `hermes-xiaov-plugin` 目录执行：

```bash
mkdir -p "$HOME/.hermes/plugins"
cp -R ./xiaov "$HOME/.hermes/plugins/xiaov"
```

如果你是更新已有安装，重新复制同一个目录即可：

```bash
cp -R ./xiaov/. "$HOME/.hermes/plugins/xiaov/"
```

### 3. 启用 Hermes platform

编辑 `~/.hermes/config.yaml`，加入或合并下面配置：

```yaml
platforms:
  xiaov:
    enabled: true

display:
  platforms:
    xiaov:
      streaming: false
      interim_assistant_messages: false
      tool_progress: "off"
      native_tool_progress: true
      tool_progress_grouping: accumulate
```

通常不需要把 token/openid 写进 Hermes 配置，插件会从 PC 套件文件里自动读取。只有自动读取失败时，才需要加 `extra`：

```yaml
platforms:
  xiaov:
    enabled: true
    extra:
      vclaw_config_path: "/Users/<you>/Library/Application Support/VClaw/.openclaw/openclaw.json"
      vclaw_settings_path: "/Users/<you>/Library/Application Support/VClaw/settings.json"
      vclaw_log_dir: "/Users/<you>/Library/Application Support/pcsuite/log/VClaw/claw"
```

如果确实无法读取 PC 套件文件，也可以手动指定 channel 字段：

```yaml
platforms:
  xiaov:
    enabled: true
    extra:
      ws_url: "wss://vivoclaw-gateway.vivo.com.cn/vivoclaw/ws"
      token: "<xiaov token>"
      openid: "<vivo openid>"
      agent_id: "<xiaov agent id>"
      device_id: "<vclaw device id>"
      device_name: "<this computer name>"
      upload_url: "https://vivoclaw-gateway.vivo.com.cn/vivoclaw/file/upload"
```

不要把包含真实 `token` / `openid` 的配置提交到仓库。

### 4. 运行 doctor 检查

doctor 会检查依赖、PC 套件文件、凭据解析结果和展示配置。它会掩码输出 token/openid。

```bash
HERMES_PY="$HOME/.hermes/hermes-agent/.venv/bin/python"
[ -x "$HERMES_PY" ] || HERMES_PY="$HOME/.hermes/hermes-agent/venv/bin/python"

PYTHONPATH="$HOME/.hermes/plugins:$HOME/.hermes/hermes-agent" \
  "$HERMES_PY" -m xiaov.doctor
```

JSON 输出：

```bash
PYTHONPATH="$HOME/.hermes/plugins:$HOME/.hermes/hermes-agent" \
  "$HERMES_PY" -m xiaov.doctor --json
```

期望结果：

- `ok: true`
- `requirements.websockets: true`
- `requirements.cryptography: true`
- `credentials.token` 和 `credentials.openid` 不是空值
- `paths.vclaw_config.exists` 或其它 VClaw 来源至少能解析出 token/openid
- `display.native_tool_progress: true`

`send_message_media_patch_installed_in_process` 在独立 doctor 进程里通常是 `false`，这是正常的。gateway 发现并注册插件时才会在当前 gateway 进程里安装这个 hook。

### 5. 重启 Hermes gateway

按你安装 Hermes 的方式重启 gateway。macOS launchd 示例：

```bash
launchctl kickstart -k "gui/$(id -u)/ai.hermes.gateway"
```

然后看日志：

```bash
tail -f "$HOME/.hermes/logs/gateway.log"
```

正常日志应包含类似内容：

```text
Connecting to xiaov...
[vivo XiaoV] Connected ws=wss://vivoclaw-gateway.vivo.com.cn/vivoclaw/ws ...
✓ xiaov connected
[vivo XiaoV] Registration acknowledged
```

看到 `Registration acknowledged` 后，就可以从 vivo 手机上向这个 XiaoV channel 发消息测试。

## 配置来源优先级

插件按下面顺序解析 channel 配置：

1. Hermes `platforms.xiaov.extra` 或 `XIAOV_*` 环境变量
2. VClaw `.openclaw/openclaw.json` 里的 `channels.xiaov`
3. PC 套件 OpenClaw 运行日志里的最新注册配置
4. VClaw `settings.json` 里的 `vivoUserInfo`
5. 插件内置默认值

支持的常用环境变量：

```text
XIAOV_WS_URL
XIAOV_TOKEN
XIAOV_OPENID
XIAOV_AGENT_ID
XIAOV_DEVICE_ID
XIAOV_DEVICE_NAME
XIAOV_UPLOAD_URL
XIAOV_VCLAW_HOME
XIAOV_PCSUITE_HOME
XIAOV_VCLAW_CONFIG_PATH
XIAOV_VCLAW_SETTINGS_PATH
XIAOV_VCLAW_DEVICE_IDENTITY_PATH
XIAOV_OPENCLAW_DEVICE_IDENTITY_PATH
XIAOV_OPENCLAW_PAIRED_DEVICES_PATH
XIAOV_VCLAW_LOG_DIR
XIAOV_NATIVE_TOOL_PROGRESS
XIAOV_SKIP_CERT_VERIFY
XIAOV_DEBUG
```

`XIAOV_VCLAW_HOME` 和 `XIAOV_PCSUITE_HOME` 适合跨机器迁移时整体覆盖根目录；单个 `*_PATH` 适合只覆盖某一个文件位置。

## 支持能力

- 手机发来的文本消息会进入 Hermes agent。
- Hermes 回复会通过 XiaoV channel 回到手机。
- Hermes 主动消息、cron response 会通过 XiaoV proactive message envelope 发送。
- 本地图片、音频、视频、文档可以走 XiaoV 原生媒体发送。
- Hermes 工具调用开始/结束可以显示为 XiaoV 原生内嵌工具进度。
- Hermes exec approval 和 plugin approval 可以通过 XiaoV channel 交互确认。

发送本地文件时，Hermes 回复或 `send_message` 内容里需要包含：

```text
MEDIA:/absolute/path/to/file.png
```

必须是绝对路径，并且 gateway 进程需要能读取这个文件。

## 运行时 hook 说明

插件注册时会安装两个 Hermes runtime hook：

- `send_message` media hook：Hermes 向 `xiaov` 发送本地文件时，hook 会改走当前在线的 XiaoV adapter 上传并发送原生媒体。
- tool-progress hook：Hermes tool-call hooks 会转成 XiaoV 原生进度事件，由 `display.platforms.xiaov.native_tool_progress` 或 `XIAOV_NATIVE_TOOL_PROGRESS` 控制。

兼容性说明：`send_message` media hook 目前仍然是 runtime monkeypatch，因为 Hermes 还没有给这个路径暴露插件级媒体发送扩展点。升级 Hermes core 后需要重新跑 doctor 和一次媒体发送测试。以后如果 Hermes 提供正式 extension point，这段 hook 应迁移过去。

## 常见问题

### 手机上显示离线

先确认 gateway 日志里是否有 `Registration acknowledged`。如果没有：

- 运行 `xiaov.doctor --json`，确认 token/openid 能解析出来。
- 打开 PC 套件一次，让它刷新 `.openclaw` 配置和 OpenClaw 日志，然后重启 Hermes gateway。
- 如果 `agent_id` 或 `device_id` 为空，优先从 PC 套件运行日志读取；仍为空时用 `XIAOV_AGENT_ID` / `XIAOV_DEVICE_ID` 或 `extra` 手动指定。
- 如果原 PC 套件里的同一个 OpenClaw channel 也在运行，vivo 网关可能只保留一个同 device 的在线连接。测试时可以先退出 PC 套件里的原 channel，再重启 Hermes gateway。

### doctor 提示 token/openid 缺失

说明插件没有从默认路径读到 PC 套件配置。处理方式：

- 用 `XIAOV_VCLAW_HOME` 指向 VClaw 根目录。
- 或用 `XIAOV_VCLAW_CONFIG_PATH` / `XIAOV_VCLAW_SETTINGS_PATH` 指向具体文件。
- 或在 `platforms.xiaov.extra` 里手动填 `token` 和 `openid`。

### 已连接但手机消息没有进入 Hermes

检查：

- `~/.hermes/logs/gateway.log` 是否出现收到 XiaoV frame 的日志或错误。
- PC 套件是否刷新过最新 runtime registration log。
- `agent_id`、`device_id` 是否和 PC 套件当前 channel 一致。
- Hermes gateway 是否被全局 allowlist/authorization 配置拦截。XiaoV adapter 默认信任 vivo 上游鉴权，但本地 Hermes 的全局策略仍可能影响其它入口。

### 工具调用变成普通文字，没有内嵌进度

推荐配置：

```yaml
display:
  platforms:
    xiaov:
      streaming: false
      interim_assistant_messages: false
      tool_progress: "off"
      native_tool_progress: true
```

然后重启 gateway。`native_tool_progress` 也可以用环境变量覆盖：

```bash
XIAOV_NATIVE_TOOL_PROGRESS=off   # 关闭
XIAOV_NATIVE_TOOL_PROGRESS=on    # 开启
```

### 图片或文件没有原生发送

确认 Hermes 最终回复或 `send_message` 文本里包含 `MEDIA:/absolute/path`，并且：

- 路径是绝对路径。
- 文件存在。
- gateway 进程有权限读取。
- `upload_url` 不为空。
- gateway 日志里没有 upload 失败。

如果只是把本地路径写成普通文字，手机端只会收到文字，不会收到原生媒体。

## 更新插件

更新代码后重新复制插件目录并重启 gateway：

```bash
cp -R ./xiaov/. "$HOME/.hermes/plugins/xiaov/"
launchctl kickstart -k "gui/$(id -u)/ai.hermes.gateway"
```

再运行 doctor 和一次手机消息测试。

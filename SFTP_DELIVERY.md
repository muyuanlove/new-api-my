# 会话日志 · 独立 SFTP 交付

交付格式：2026-12-17 版，归档代码 `month`。默认关闭。与 S3 是两条独立的出货路径，**不要把原有 S3 的 `.jsonl.gz` 改名上传**。本模块不启用 S3、不改变 S3 的训练样本筛选、已备份标记、每日统计或分区清理规则。下述轨迹准入属于 SFTP 专用规则。

## 后台连接设置（主节点）

Root 用户通过 HTTPS 登录，在「会话日志 → SFTP 交付」顶部保存**服务器地址、用户名、密码**。其余四项按接收方规范固定显示：端口 22、协议 SFTP、可写目录 /upload、数据归档代码 month。归档代码是每条 metadata.json 的 providerCode，不是密码或目录层级。密码只写，换地址或用户名须重新输入密码。保存不是连通性测试，也不是交付授权。

- 仅主节点允许写入。需要 15 分钟内新登录的 Root 浏览器会话；个人令牌无权读取或更新。反代须保留原始 Host，覆盖传入的 X-Forwarded-Proto 为 https，并限制 TRUSTED_PROXIES 为实际的反代 IP/CIDR。不要通过明文 HTTP 输入密码。后台连接限公网地址。
- 后台保存的连接位于工作目录的 .sftp-connection.json（Docker 默认 /data）。口令使用 AES-256-GCM 加密并绑定连接参数。优先从稳定 CRYPTO_SECRET 派生独立密钥，未设置时生成 .sftp-connection.key。保护并持久化目录、密钥及备份；丢失原密钥需重新输入密码。禁止将密钥或配置提交至仓库。
- 未设置 CONVERSATION_SFTP_CONFIG 时可以保存连接，但**不入队、不发送**。服务器负责授权渠道、模型、交付模式和可信 SSH 指纹。使用后台连接时可在下方 JSON 中省略 host、username、password_file；保留 host 或 username 则将其作为对接方限制，后台不能改为不匹配的值。未保存过后台连接时，原文件模式完全保留。已保存的后台密码不会与旧密码文件混用，主机密钥验证失败时不发送密码。
- 主节点保存后在当前包收尾后重新读取配置，不打断在途文件。账号或主机变化会隔离旧队列。独立 CLI 和从节点必须使用相同连接及策略（同一只读副本或共享挂载），从节点需要重启同步；只有一个主节点可写。要回到纯文件模式，停止服务后妥善移出后台连接文件并恢复完整文件配置，再启动。
- 安全检查参考 OWASP Authentication、Session Management、CSRF Prevention、Password Storage（外部认证可恢复口令的例外）与 Cryptographic Storage Cheat Sheets。覆盖近期登录、同源 HTTPS、拒绝个人令牌、版本冲突、密文绑定、主机指纹和模拟登录；不代表真实接收端已验收。

## 上线前

1. 用单独的关系型日志库 `LOG_SQL_DSN`，主节点启动会自动迁移三张 `conversation_sftp_*` 表。仅允许一个交付主节点；多实例使用同一个日志库、相同的授权范围，非主节点只入队。原有的全局采集开关、渠道采集开关、内存及磁盘保护仍生效。
2. 仅指定已确认是**真实用户 Agent 交互**且可独家交付的渠道和官方模型，不接收脚本刷量、自动化/批量或合成任务。启用前核实第三方处理、用途、跨境授权、独家约束、上游内容安全和后续专业脱敏范围。系统只对 SFTP 副本做自动粗脱敏，**不等于已匿名化或已合规**。切勿把对接文件、凭据、预检包或对话放入仓库、镜像或日志。
3. 在受控目录创建只读配置文件；环境变量 `CONVERSATION_SFTP_CONFIG` 指向其**容器内绝对路径**。下方主机、用户、渠道、平台、模型仅为示例。地址和用户名用对接文件给出的值，端口固定为 22。不要在地址里带协议、端口、路径或密码。
4. 先选择 `queue`。只收集待交记录，不连接 SFTP；如无待交计划，请关闭而非长期入队。观察「会话日志 → SFTP 交付」的排队、暂存、退回和预检拒收数量。CLI 可生成本地预览。
5. 通过可信渠道向接收方核实 **SSH 主机公钥的 SHA256 指纹**，不要把首次未验证的网络扫描结果当成可信凭据。纯文件模式用独立的只读密码文件，进程可读、权限 `0400` 或 `0600`，不超过 4096 字节。文件模式的口令不在 JSON、环境变量、浏览器或命令行内传递。指纹不匹配时不会发送密码。
6. 配置 `pilot` 后重启应用，**最多试交 1 个包，单包最多 300 条**，数量也受待交记录和压缩后大小限制。先请接收方确认格式、到达情况和历史说明文件约定，再人工改成 `automatic` 并重启。上传成功不是验收通过。队列或试交等待时仍会持续入队；暂停采集与暂停发送是不同操作。
7. 服务器策略文件变更请重启后确认；后台保存连接时主节点也会重新读取策略。移除环境变量并重启即可关闭新入队和发送，不会删除已排队数据。来源渠道及模型清单、平台、主机或账号变化会隔离旧队列，避免发给错误接收方；先处理旧队列再变更。仅切换模式、密码轮换、已核实的主机密钥更新不会改变队列归属。

```json
{
  "mode": "queue",
  "host": "sftp.example.invalid",
  "username": "REPLACE_WITH_ASSIGNED_USER",
  "password_file": "/run/secrets/month-password",
  "host_key_sha256": "SHA256:REPLACE_WITH_VERIFIED_FINGERPRINT",
  "channels": {
    "3": { "platform": "openai", "models": ["gpt-6-astra", "gpt-6-sol", "gpt-5.6-sol"] },
    "4": { "platform": "anthropic", "models": ["claude-fable-5-1", "claude-fable-5", "claude-opus-5-5", "claude-opus-5"] },
    "5": { "platform": "ai_studio", "models": ["gemini-2.5-pro", "gemini-2.5-flash"] }
  }
}
```

Docker Compose 仅合并到当前应用服务（示意，不要覆盖已有环境变量、网络或卷）。将目录及文件权限限定给应用运行用户，勿创建公开可读的 secret。

```yaml
environment:
  - CONVERSATION_SFTP_CONFIG=/run/secrets/month.json
volumes:
  - /private/month/month.json:/run/secrets/month.json:ro
  - /private/month/password:/run/secrets/month-password:ro
```

`queue` 不要求密码文件或主机指纹；初次可省略密码挂载。已有文件绑定挂载在宿主机上被替换后，需确保容器内挂载已更新。未配置、配置无效或无关系型日志库均不发送。

## SFTP 轨迹准入（2026-12-18 补充口径）

只把满足下列条件的**单次请求、完整历史和当前回复**按真实请求 ID 交付。实时写入、指定文件历史导入和退回修正都执行相同的模型、格式、质量和脱敏检查；不把 S3 的 `valid` 直接当作通行证，也不要求 S3 的工具配对百分比。只有显式配置的授权渠道能入队，不需要逐条人工审批。变更规则版本将隔离旧队列，不会自动发送未经本版检查的历史记录。

1. **来源与完整性**：实时路径沿用全局和渠道采集开关、内存及容量保护。只接纳有用户 ID 的真实业务路径，跳过内部渠道自测、控制台 Playground、未授权渠道或配置外型号。历史文件须由有权限的操作员确认来源。仅成功的 2xx 请求，必须有真实回复、实际 ID、时间和整数用量，不准从计费值补数；失败、截断、接口明确标记的安全拒绝、显式批处理/合成标识（包括元数据中的字符串标记）、多候选和已识别的测活不计入。两轮合格历史后追加的纯测活也不能作为当前任务交付。
2. **两轮以上**：至少两次有效用户发言，中间有模型回应，当前模型回复也必须有效。只看提交的实际历史，不依靠相同 sessionId 关联拼接；连续分段、系统提示、SSE 增量、单纯工具结果不增加用户轮数。只有一次用户任务、工具调用多次也不合格。
3. **Agent 证据**：至少一组模型调用和其后对应的非空工具返回，单纯声明 `tools`、纯聊天或无对应结果的调用不算。Responses 使用 `call_id`，Claude 用 `tool_use.id` 与 `tool_result.tool_use_id`，Chat 使用 `tool_call_id`，Gemini 原生按 `functionCall` / `functionResponse` 的 ID 和名称匹配，两侧都没有 ID 时用同名匹配。程序不能从报文本身证明真人、独家授权、用户地区或未伪造来源。
4. **型号与附加检查**：
   - GPT 只收表中三款：`gpt-6-astra`、`gpt-6-sol`、`gpt-5.6-sol`。要求 Responses 纯文本；请求已显式设置 `store:false`、`include` 含 `reasoning.encrypted_content`、`prompt_cache_key` 非空。拒绝只引用服务端历史的请求；提交历史和输出中每个完整的 reasoning 项都要有非空 `encrypted_content`，流式允许开始项暂不带密文，但已出现的推理项必须在完成事件中保留，有 ID 时核对 ID。保留现有 effort 和 mode；effort 有值时须为 none/minimal/low/medium/high/xhigh/max，高档位（high / xhigh / max）、pro 是偏好，不是硬门槛。不改客户端或上游请求，不生成、解密或补写缺失字段。
   - Claude 只收表中四款：`claude-fable-5-1`、`claude-fable-5`、`claude-opus-5-5`、`claude-opus-5`。当前回复需有非空的服务端签名；流式识别同一 thinking 块的签名事件，普通文本内出现单词 signature 不算。只检查结构和存在性，不声称验签。按来源方确认，**不做地区判断**；不得因此接入违反对接地域约束的渠道。
   - Gemini 是业务方补充范围，按配置中逐个列出的 `gemini-...` 官方型号收取。支持原生 generateContent / streamGenerateContent 及 Chat Completions；不套用 GPT、Claude 的特殊字段。GLM、Kimi、已停用的型号及其他系列不交付。示例不是自动授权名单。
5. **仅粗脱敏**：交付副本中命中的常见身份证号、电话、邮箱、显式姓名/地址、凭据字段等替换为 `<|mask_privacy|>`，包括可解析的工具参数、返回和跨片段文本。保留上游真实 ID、签名和加密字段；不修改普通日志、S3 或发送给调用方的内容。拦截部分明确的恶意指令、私钥和不安全的结构；不替代上游的内容安全、语义审核和后续专业脱敏。未识别的人名、隐含地址、任意嵌套文本或非文本介质可能仍含敏感信息。未经确认不可试交真实数据。

“会话日志 → SFTP 交付”显示近七天实时候选的拒收原因。渠道未授权/未开启、内部自测等在生成候选之前跳过，不计入拒收数。离线文件每批按事务处理，存在不合格行会整批回滚，不影响现有上传。

## 交付格式和时间

按本账号专用的上传说明使用对方指定的 `/upload` 与 00:45 截止时间；通用轨迹文件中的自建下载服务器、`/maasData/archive` 和 02:00 拉取是另一种传输部署方案，本模块不会开启 SSH/FTP 监听或切换接收方。

- 仅允许获准渠道 + 实际上游模型白名单，模型名必须与上游 `request.model` 一致。Gemini 原生请求没有该字段时，在线使用网关实际转发的上游模型，历史导入从 `/models/<模型>:generateContent` 或 `/models/<模型>:streamGenerateContent` 路径读取；只写入 `metadata.modelName`，不改原请求。平台配置限定 `aws`、`anthropic_on_aws`、`anthropic`、`azure`、`openai`、`vertex`、`ai_studio`。由管理员核对平台与模型的真实性，不能使用自定义别名或通配符。
- 按最终转发协议读取真实上游 ID。2026-12-18 补充确认：允许下列原生 ID，**不要统一改成 `resp_`**。保留兼容附件旧样例中的 `resp_` + 40–64 位十六进制。目录名、`metadata.requestId` 与实际响应 ID 必须逐字相同。

| 协议 | 原生 ID 来源 | 真实用量 |
| --- | --- | --- |
| `OPENAI_RESPONSES` | `id`、`response.id` 或流式 `response_id` 中的 `resp_...` | `usage.input_tokens` / `output_tokens` |
| `OPENAI`（Chat Completions） | `id` 中的 `chatcmpl-...` | `usage.prompt_tokens` / `completion_tokens`，流式须有用量事件 |
| `ANTHROPIC`（Claude Messages） | 同步 `id` 或流式 `message_start.message.id` 中的 `msg_...` | 同步读取 `usage`；流式从起始消息读取输入、从后续 `message_delta` 等读取累计输出，不重复相加，不用起始输出数冒充最终值 |
| `VERTEX`（含 Gemini 原生） | `responseId` 或 `response_id` 的原始安全标识 | `usageMetadata.promptTokenCount` / `candidatesTokenCount`；不从总量反推，也不另加思考用量 |

- ID 只接受单层安全目录名，不截断、不转码、不从正文、工具 ID 或内部网关号生成。按原值的摘要全局去重。真实用量必须为非负整数，保留明确的 0；同一响应出现冲突 ID、缺失状态码、用量、原始事件或采集截断时不交付。交付规则不更改业务计费或 S3 质量筛选。
- 原始会话 ID 优先；没有明确会话字段时读取 `request.client_metadata.session_id`，仍无值则按脚本使用空字符串。时间取真实完成时间，缺失时用开始时间；导入原始文件另支持接收时间。统一北京时间（UTC+8）。
- 路径 `/upload/yyyy-MM-dd/batch_00001.tar.gz`，数字编号由日志库分配，不保证每天从 1 重新开始。每天持续发送，北京时间 00:00–00:44:59 优先清前一天记录，再处理更早的补交；不中断已开始上传的文件，不跳过待核实的发布。目标在次日 **00:45 前**完毕。达到 00:45 后仍未发布的旧包按最新日期重新打包。补交只替换 `requestTime` 日期，保留真实北京时间时分秒；真实数据日期写入包外同名 `.tar.gz.note.txt` 说明。文档未指定随附说明的文件名，试交时应核实接收端约定。时限仍受机器时钟、连通性、积压量和运维模式影响。
- 单包以 tar 和 gzip 完整关闭后实际字节数为准，最大 **104857600** 字节；接近 92 MiB 时提前收包，若仍超限则退回整个末尾请求重打。自动模式每包最多 900 条。单条自身超限计为拒收，不拆分。包内没有额外目录、索引、说明或日志。每条恰好三个文件：

```text
<真实上游 requestId>/
  metadata.json
  biz_request.json
  biz_response.json           # SYNC，单个 JSON 对象
  或 biz_stream_response.jsonl # STREAM，每行一个 SSE 事件 JSON，不含 data:、[DONE]
```

`metadata.json` 恰好包含 `requestId, sessionId, requestTime, httpStatus, protocol, requestMode, modelName, platform, inputTokens, outputTokens, providerCode`。ID 与目录完全一致，时间格式为 `yyyy-MM-dd HH:mm:ss`，状态码和两项用量为整数。

## 本地预检、历史导入和退回

以下命令使用**同一份日志库配置**，只支持 `queue` 模式，不启动 HTTP、不会访问 SFTP。先停止所有发送器并完成数据库迁移。配置在运行环境中提供，不自动加载其他路径的 `.env`。示例中 `/new-api` 是容器内程序。原始文件和预览目录仅限获授权运维人员访问，预览结束后按数据处理约定清理。

```sh
# 对已有待交队列做离线预览。使用新的绝对目录；不预占编号、不改变状态。
/new-api sftp preview /private/review-001

# 在持有对接脚本的受控环境中，按 preview 输出的 date= 日期复核。
python3 supplier_tool.py verify --dir /private/review-001 --date 2026-12-17
```

预览按相同的截止时间优先级取一个未预留的数据日，最多 300 条，固定示例名 `batch_00001.tar.gz`，不是正式分配的批次。**不要把预览手工再传一遍**。正式试交在重新读取队列时生成，若数据或业务日发生变化，内容可能不同。

注意：2026-12-17 附件原版 `check` / `build` 的源文件解析只认 `resp_`，会误拒绝新增原生 ID。使用本模块的 `import` 和 `preview`，再用原版 `verify` 复核成品。通过验包只说明结构合规，仍需接收方试交验收。

历史数据仅按运维人员明确指定的私有原始 `.jsonl` / `.jsonl.gz` 导入，不扫描旧会话库，也不能从重建后的最终回答还原 SSE。每行遵循随附工具的输入格式：`request` 对象、`response` 对象或原始 SSE/JSON 字符串、`path`、整数 `status_code`、`completed_at` / `started_at` / `received_at` 至少一个，`session_id` 可选。时间按 ISO 8601，缺少时区视为 UTC。只接受配置白名单中的渠道和模型。渠道 ID 必须对应文件的实际渠道。文件为绝对路径、普通文件、权限 `0400` 或 `0600`；每行上限 256 MiB。按小文件导入，每次命令最多 15 分钟；同一命令中任一条不合格、重复或文件损坏，整次事务回滚。历史导入只写独立队列，不增加会话采集量。

```sh
# 按渠道成对传入；只入队，不能当普通 S3 成品使用。
/new-api sftp import 3 /private/raw/openai.jsonl.gz

# 若接收端明确退回第 12 包，按 .reason.txt 修正源文件后执行：
/new-api sftp correct 12 3 /private/fixed.jsonl.gz
# 多个渠道使用同一条命令：在末尾追加 渠道ID 原始文件绝对路径。
```

只有已标为退回的批次可修正，修正必须覆盖该整包的原始 ID 及数据日期；不允许无关行、缺条、跨批或重复。修正后内容重新进入队列，正式发送时重新分包编号。禁止不按退回原因直接重传。未提供真实 ID、用量、原始事件的历史记录应向接收方说明，不能伪造元数据。

## 运维与恢复

- Root 浏览器会话访问「会话日志 → SFTP 交付」。接口 `GET /api/conversation_logs/sftp` 只读，返回连接地址、用户名和密码保存状态，不返回密码、密文、业务正文或远程错误原文；仅可见时每分钟刷新。展示最近 50 包、较早仍需处理的包（最多 50 个）及最近七天的预检拒收原因。排队数不含已组包记录。
- 实时交付候选与源记录和每日采集计数同事务写入独立日志库。发送不依赖 S3，也不受源记录被正常清理影响。排队期间即使关闭旧日志的原始正文保留，SFTP 队列仍会暂存经粗脱敏的压缩副本；**压缩不是加密**。保护数据库、备份、日志、临时目录及磁盘余量。逻辑采集上限不代表队列实际占用；长时间断网或仅入队要监控物理磁盘。
- 单发送器串行上传每个完整包；仅使用 SFTP 子系统。先独占创建随机隐藏 `.part`，传完关闭并核对长度、发送内容 SHA256，写入持久化发布标记后再改为正式名；绝不主动覆盖正式包。要求服务端允许临时文件、目录列表、文件属性查询和同目录重命名。持续发送时续期，停滞约 5 分钟到期。已明确尚未发布的错误通常约 2 分钟后重试；只重试该任务，不会退回 S3。正常关停时停止取新包，当前文件与 HTTP 共用 `SHUTDOWN_TIMEOUT_SECONDS` 关停预算（默认 120 秒），容器 `stop_grace_period` 应略长于该值。Linux 内部打包临时文件在写正文前解除文件名，本地预览包除外。网络突然中断可能留下未发布的隐藏临时文件，须与接收方核实后处理。
- 已上传后清除队列正文，保留去重摘要及批次记录。正常移走、目录变空**不会重传**。自动/试交模式约每 15 分钟检查近七天已送包的 `.reason.txt` 文件名，不读取其正文；七天后只保留本地回执，不代表业务验收。请和接收方约定退回窗口并保留可授权修正的原始输入。自动运行期间的处理速度和截止时间需要在实际线路验收。
- 若程序在正式更名和本地记账之间异常退出，批次停在 `publishing`，暂停后续发送。**先向接收方核实文件名和 SHA256**。不能靠空目录判断未收到。确认所有发送节点不再工作，切换为 `queue` 后，选择下方一条命令。仅当前配置范围和摘要完全匹配的待核实包可执行；无法确认则不要运行。

```sh
# 已确认收到：只确认回执、释放队列正文，不再次发送。
/new-api sftp resolve 12 "$BATCH_SHA256" received
# 已确认从未收到：解除该包的发布锁，回到待上传状态。
/new-api sftp resolve 12 "$BATCH_SHA256" not-received
```

处理完成后按验收状态恢复 `pilot` 或 `automatic`。远端退回文件、预览包和收据均不可作为第三方共享附件。

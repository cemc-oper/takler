故障排查
========

恢复、取消或切换受阻时，先按 :doc:`handoff` 确认提交权和外部尝试。
记录原操作编号与选择的检查点来源，保留处置记录，避免再次派生。

本页按**症状**组织，每条给出最可能的原因、定位命令与参考页链接。
通用的第一步永远是看日志：服务日志（控制台或 ``TAKLER_LOG_FILE``
，级别由 ``TAKLER_LOG_LEVEL`` 控制）与审计文件（见
:doc:`/operation/logging` 与 :doc:`/operation/audit` ）。

服务启动被拒或摘要未加速
------------------------

#. 先按 :doc:`packages` 用实际命令所属环境的 Python 复查包、来源和动态库。
   命令帮助可以在没有 Core 时显示。只装主包的客户端仍可远程查询，本机服务
   报 ``requires takler-core-native`` 时检查解释器、ABI 与目标安装角色。
   应在新环境安装同一批 ``takler[server]`` 和 Core，保留原环境。
#. ``incompatible takler-core-native service API`` 表示服务能力校验失败。
   检查是否残留旧包、源码目录或其他解释器的扩展，核实运行服务的入口和
   ``TAKLER_CORE_BACKEND``。服务需要 API 10 和完整的调度、监控与恢复接口。
   切勿把后端设为 ``python`` 尝试绕过。
#. 若查询成功但接收器为 ``python``，先确认是可加速的内置初始摘要。
   自定义传输或模型、增量、详情和完整快照另走各自路径。发现 Core 后，
   缺少 ``SUMMARY_API=1``、接收器符号不全或库无法导入都可能改用严格
   Python。保留故障日志，检查独立校验结果，再用干净的纯客户端对照。
   不要在生产服务环境卸载 Core，也不要因读取失败重发写命令。

交接时收据暂时不可读
--------------------

``source_busy`` 表示本次无法取得完整历史。若同时看到 ``history_rollback``，
本次空结果也可能来自尚未结束的读取。此时不能认定从未受理，也不能忽略
前缀告警。保持暂停和占用，查独立执行方、已经保存的收据前缀和后续记录。
在能读取完整历史后重新核对每页。前缀仍不一致时继续阻止交权。

离线检查时可能看到保存地址与读取器默认地址 ``localhost:33083`` 不一致。
先区分离线输出与实际服务日志。逐项核实原作业的 gRPC 或 HTTP 回报地址、
端口归属和当前监听配置。无法确认回报仍能按原身份到达时，停止切换。
后续按 :doc:`handoff` 操作。

连不上服务（退出码 4 ）
-------------------------

``ping``、``show``、``coroutine`` 可在默认 ``60`` 秒查询重试窗口内
重试；所有变更命令（含 child）只发送一次。连接失败通常以退出码 ``4``
结束；变更命令即使未收到响应，也不能推断服务端没有执行。按顺序检查：

#. **服务在不在。** 服务进程是否存活、监听端口是否是预期的
   ``33083`` （ ``ss -tlnp | grep 33083`` ）；服务日志里应有启动
   记录。
#. **地址对不对。** 客户端地址解析链为 ``--host`` / ``--port`` >
   ``TAKLER_CONNECT_FILE`` 指向的 ``connect.yaml`` >
   ``TAKLER_HOST`` / ``TAKLER_PORT`` > ``localhost:33083`` ——
   环境里残留的 ``TAKLER_CONNECT_FILE`` 指向旧文件是常见原因，用
   ``echo $TAKLER_CONNECT_FILE`` 确认。参考 :doc:`/guide/cli`
   与 :doc:`/operation/connect-config` 。
#. **是不是 TLS 握手失败。** 服务端启用了 TLS 而客户端没有配置
   ``TAKLER_TLS_CA_FILE`` （或反之）时，握手失败在客户端表现
   为 gRPC ``UNAVAILABLE`` ——**与「服务不在线」无法区分**；
   查询可重试，写命令只发一次。两边 TLS 配置要成对，见下文「 TLS 握手
   失败」。

查询可用 ``TAKLER_TIMEOUT=5`` 缩短重试窗口（ ``0`` 表示只试一次）；
该设置不会让写命令自动重试。

ping 通但其他命令全被拒绝（退出码 1 ）
--------------------------------------

``ping`` 是唯一免鉴权的命令，它能通只说明网络与 TLS 正常。其他命令
报 ``PermissionDeniedError: ... UNAUTHENTICATED: ... refused:
missing_credential`` 或 ``PERMISSION_DENIED: ... refused:
invalid_credential`` / ``not_in_whitelist`` 时，问题在凭据：

* ``missing_credential`` ：服务端 ``auth_mode: enabled`` 而客户端
  没带上 ``takler-secret`` ——检查 ``TAKLER_SECRET_FILE`` 是否设置、
  指向的文件是否可读。客户端读不到密钥文件时**不会报错**，只记一条
  WARNING 后不带密钥发请求，所以先看客户端日志里有没有
  ``Cannot read Operator_Secret_File ...`` 。
* ``invalid_credential`` ：密钥对不上——客户端与服务端读的
  ``operator_secret_file`` 内容不一致（常见于密钥轮换只改了一端，
  见 :doc:`/operation/security` 的轮换一节）。
* ``not_in_whitelist`` ：密钥正确但用户不在
  ``operator_whitelist_file`` 里。审计文件（ ``event`` 为
  ``denied`` 的记录）能查到被拒绝的用户与来源地址，见
  :doc:`/operation/audit` 。

配置细节见 :doc:`/operation/security` 。

监控空白或显示旧版本
--------------------

先在客户端环境中运行 :doc:`/guide/monitoring` 的只读脚本。使用 TUI
当前实际连接的地址、端口和传输。只记录范围、版本、采样时间、错误类别及
批次进度。排查时避免复制含参数值、文件内容或外部作业标识的完整原文。

.. list-table::
   :header-rows: 1
   :widths: 31 69

   * - 状态或错误
     - 下一步
   * - ``receiving``、``confirming``
     - 对照当前和目标版本、页数与记录数。冷启动可能仍在校验分块或确认。
       保留上个完整版本，等待确认后再据此判断
   * - ``paused``、``stale``、``disconnected``
     - 先看 ``auto`` 开关。暂停时按 ``r`` 可单次刷新。若网络中断，
       核实地址、TLS 和连接状态。恢复前不据旧数据执行控制
   * - ``history_lost``、``pending_keys``、``pending_bytes``、``batch_expired``
     - 检查是否长时间离线、变更积压或传输超过单批时限。重新建立完整基线，
       缩小范围。对照 :doc:`/develop/monitor-performance` 定位慢环节
   * - ``resource_exhausted``、``field_too_large``
     - 核对同一身份的读者和等待者，关闭闲置会话。检查字段大小、组装和
       保留预算。可明确减少所选字段，记录覆盖范围，不能用截断结果冒充完整结果
   * - ``denied``、``permission_denied``
     - 核对运维密钥、凭据轮换和权限。清除原缓存和导出副本，重新授权再取基线
   * - ``unsupported_capability``、``unsupported_projection``
     - 先核对版本、入口和所需字段。只有确认旧查询能力后才使用兼容模式。
       不支持的投影需要检查节点类型和公开字段。见 :doc:`monitor-upgrade`
   * - ``session_changed``、``scope_missing``
     - 查服务重启或定义替换记录。按新实例、范围、定义代次和尝试核对目标，
       丢弃旧读者位置，必要时做在途对账

预检未通过或等待超时
--------------------

* ``undefined`` 或 ``missing_parameter`` 时按报告中的节点、字段和行号
  查模板变量及继承来源。``outside_roots`` 或 ``unsafe_root`` 时逐级检查路径和
  符号链接。仅为所需目录授权。``unverified`` 时检查动态模板、外部引用、
  扩展与平台支持，保留尚未验证的部分。预检没有提交作业，无需回收令牌。
* ``timeout`` 只结束这次观察。先看 ``last`` 是否为空，再看最后可信版本、
  每个任务的尝试、最近检查时间、服务暂停和祖先状态。有可信采样时可按
  :doc:`/guide/results` 用原目标再次观察。遇到换代或换尝试先核对业务意图。
* 若出口一直排队而必需分支已经失败，把该分支加入 ``required``。只有
  ``complete`` 的状态标签、没有匹配尝试的完成依据时，需要另查上报和实际产物。
  观察超时、进程退出、服务回执丢失是三个不同事实。不要自动重发提交命令。

任务卡在 queued
---------------

``queued`` 表示尚未提交；先用 ``server-status`` 核实服务不是 halted，
再确认所属 flow 已 ``begin``。服务 running 时，任务只在以下检查全部通过才提交：
未 suspended 、时间依赖已到、 trigger 表达式为真（含事件、标尺、
变量条件）、限额令牌可用，且状态不是 ``aborted`` （ aborted 的任务
**不会** 自动重跑）。

用 ``takler-client-py show --scope /flow/task --show-all`` 查看目标任务
（或在 TUI 的属性 / 参数页，见 :doc:`/guide/tui` ）看 trigger
表达式、时间依赖、事件 / 标尺当前值与限额占用；对照
:doc:`/guide/trigger-expression` 检查表达式引用的节点路径与状态。
若使用内置自动 Shell，还要检查是否有大量提交命令正在排队或运行。
本地名额不足时不创建新尝试，等名额归还后调度器会自动复核。
``free-dep`` 和 ``run --force`` 会改变正常依赖语义，不能用来增加容量。
参见 :doc:`scheduling`。

注意 takler 没有 date / day / cron 依赖（见
:doc:`/guide/ecflow-differences` ），排查时不用考虑日历日期条件。

任务卡在 submitted
------------------

``submitted`` 表示任务进入提交阶段，尚未收到有效的 ``init``。它可能还在等本地
进程槽，也可能已经被外部系统接收。本地提交命令有排队与执行时限，
服务没有从 ``submitted`` 等到 ``active`` 的整体时限。

直接使用 ``orvix submit`` 时，若提交进程报错且无法证明外部没有接收，
查询摘要会显示 ``submitted; submission unknown``，详情的 ``runtime``
组提供 ``submission_unknown_reason``。保存成功的检查点保留当前
``attempt_id``、作业文件引用和 Limit 占用。恢复服务后仍保留。
``requeue``、``run --force``、重新 ``begin --force`` 和批量 ``force`` 不能清除它。
``server-halt`` / ``server-resume`` 只改变服务调度门控，不解除隔离。

#. **看本轮文件引用。** 用 ``takler-client-py snapshot --scope /flow/task --stream``
   读取目标详情，确认最后一行有 ``complete``，再核对本轮
   ``attempt_id`` 和允许展示的 job/jobout/orvix 路径。默认文件名包含
   UUID： ``{TAKLER_HOME}{节点路径}.job{attempt_id}`` 与
   ``{TAKLER_HOME}{节点路径}.{attempt_id}``。文件缺失不能单独证明
   外部作业没有接收提交。
#. **检查 ``TAKLER_SHELL_JOB_CMD`` 。** 自定义的作业命令如果把默认
   模板包了一层且吞掉了真实退出码 / 没有真正执行 ``{{TAKLER_JOB}}``
   ，命令「成功」返回而作业从未运行，见
   :doc:`/guide/job-management` 的警告。
#. **检查执行权限。** 服务只给作业文件加**所有者**执行位，其余权限
   位来自服务进程的 umask ；以其他账户提交时可能无权执行。
#. **作业跑了但 ``init`` 没回来** → 见下一条。

解除 ``submission unknown`` 前，按 ``attempt_id``、作业文件和 orvix
``.info.yaml`` 路径核对外部调度系统及其作业记录；单独的命令退出码、
文件缺失或超时不足以证明未提交。若同一 attempt 的合法 child ``init``
到达，状态转为 ``active`` 并保留 limit；child ``complete`` / ``abort``
正常释放。若外部明确证明未接收或已终结，操作员记录核实证据后，可对
单个任务执行非递归 ``force aborted`` 或 ``force complete``；该控制
命令进入审计记录。Python CLI 使用 ``--no-recursive``，Go CLI 使用
``--recursive=false``。终态后才可按需 ``requeue``。确认作业仍在运行时，
保持当前 attempt；不要使用终态 force。自定义包装命令的外部结果分类
须单独核查，目前自动隔离识别直接配置的 ``orvix submit``。

作业在跑但状态不动
------------------

作业进程活着（输出文件在增长），服务侧状态却停在 ``submitted`` /
``active`` ——child 上报没有到达或被拒绝。定位：

#. **直接在作业输出里找 child 命令的报错。** child 写命令连接失败
   只发送一次；响应丢失时先查询任务和外部作业，不要盲目重发。
#. **地址是渲染时写死的。** 作业文件里的 ``TAKLER_HOST`` /
   ``TAKLER_PORT`` 来自服务启动时宣告的地址；服务重启换了地址后，
   旧作业的上报继续发往旧地址。恢复时地址不一致会在日志里留下分级
   记录，见 :doc:`/operation/checkpoint` 。
#. **先查 attempt，再查凭据。** ``TAKLER_ATTEMPT_ID`` 缺失时 CLI
   会在发送前报输入错误；旧身份或任务已终结时，服务以
   ``attempt_mismatch`` 直接拒绝，``zombie_policy`` 不能放行。
   身份匹配后，口令或 ``init`` RID 冲突才按 Z1/Z3 等条件处置。
   判定条件与处置见
   :doc:`/operation/zombie` 。

zombie 记录刷日志
-----------------

服务日志反复出现 zombie WARNING 、审计文件里 ``event`` 为
``zombie`` 的记录持续增长，说明作业脚本或外部调用方反复发出了
冲突上报；客户端不会自动重试被拒绝的 child 命令。旧 attempt 的
上报由身份门禁直接拒绝，不受 zombie 策略影响。

处置：先按审计记录里的 ``target`` 与 ``peer`` 找到作业并确认它
是否仍应运行。对通过身份门禁的冲突，可按
``security.zombie_policy`` 的既有语义处置；``fob`` 或 ``adopt``
不能接纳旧 attempt。三种策略的语义见
:doc:`/operation/zombie` 。

快照恢复失败
------------

有快照文件但服务拒绝启动时，查看启动日志： ``failed to parse checkpoint
file ...`` 表示该文件不可用并尝试下一级； ``could not restore from the
checkpoint file ... nor from the backup file`` 表示两份都不可用。
未知 Task 类型或运行字段错误会拒绝整份快照，不跳过单个 flow。
逐条对照 :doc:`/operation/checkpoint` 的「恢复失败时怎么查」一节。

TLS 握手失败
------------

**客户端侧** 的表现分两种：

* CA 证书文件本身不可用（不存在、为空、不是合法 CA ）：报错发生在
  **请求发出之前** ， stderr 一行 ``InvalidRequestError: cannot read
  TLS CA certificate file ...`` ，退出码 ``1`` ——这是配置错误，
  修文件即可。
* 握手在连接时失败（证书不受信任、主机名不匹配）：表现与「连不上
  服务」相同；查询可重试，写命令只发一次。主机名不匹配
  时用 ``TAKLER_TLS_SERVER_NAME`` 指定证书上的名字（例如证书签给
  短主机名而客户端按全名连接）。

**服务端侧** 的配置错误在启动时暴露：证书与私钥只配置了一个、文件
不可读、证书与私钥不匹配，都会打印一行原因并以退出码 ``1`` 拒绝
启动，不会降级为明文。完整校验规则见 :doc:`/operation/security`
的 TLS 一节。

作业脚本渲染失败
----------------

症状是任务直接变成 ``aborted`` （不是卡在 queued / submitted ），
服务日志有一条 ``job_submission`` 相关的 ERROR 。渲染失败的三类
原因：脚本文件（ ``TAKLER_SCRIPT`` ）缺失、 ``{% include %}``
在搜索路径（脚本所在目录 + ``TAKLER_INCLUDE`` 列出的目录）里找
不到、模板语法错误。注意**引用未定义的变量不算渲染失败**——
Jinja2 默认渲染为空字符串， ``check_job_creation`` 也检查不出来，
作业会带着空参数跑起来。渲染模型与预防手段见
:doc:`/guide/task-script` ，提交失败到 aborted 的完整路径见
:doc:`/guide/job-management` 。

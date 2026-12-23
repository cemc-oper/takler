恢复前如何核对外部作业
======================

值班人员先停住所有提交入口，保留原作业的回报地址。确认旧服务已经
失去提交权，并查清正在执行的提交命令。服务失联、暂停、端口关闭或
队列只列出零个运行作业，都不足以证明没有其他提交方或未决提交。
核对期间保持全局暂停，包括使用同一 Limit 的其他 Flow。

选择启动方式
------------

* 新建仅用于经确认与旧业务隔离、没有旧作业和处置记录的空目录。
  核实服务用户、挂载、工作目录和检查点绝对路径，记录本次业务范围。
* 故障重启、升级、回退均按预期恢复处理。先保全 :doc:`checkpoint`
  的主文件、同路径的 ``.b``、私有处置记录及外部收据。在隔离副本上依次
  校验主、备，记录选中原因、**实际读取字节** 的摘要、取样时刻、
  文件状态与生效状态。备份可能更早，需要扩大核查范围。不要让损坏的
  主文件轮换掉唯一有效的备份。
* 预期恢复却找不到可用文件，或来源、挂载不对时停止启动。查清前不在
  该目录新建、写空树或向新实例转交提交权。旧版本可能将空目录当成
  首次启动，须在启动前拦截。旧版本的恢复命令即使返回 33 也可能已经
  消耗人工和恢复暂停，禁止用它试探能否放行。

在 ``connect.yaml`` 的 ``checkpoint`` 节中设置 ``expect_recovery: true``，
或在启动时传入 ``--expect-recovery``。嵌入式服务使用
``TaklerServer(expect_recovery=True)``。只在本次交接需要锁定某一份
文件时，另传 ``--checkpoint-sha256`` 或 ``expected_sha256``，值为
保全副本的 64 位小写十六进制 SHA-256。摘要本身也要求恢复。下一次
重启前按实际选定的文件更新摘要，避免误选更早的备份。

.. code-block:: console

   $ takler-server --checkpoint-file /srv/takler/state.check --expect-recovery

未指定启动意图时，只有主备与私有处置记录都缺失才按新建处理。
启动只读取普通文件。Linux 上不要用指向其他位置的符号链接充当
主备文件。恢复时先查主文件，再查备份。文件与指定摘要不符时跳过
该候选，两份都不合格则在开启监听之前退出。即使文件中没有在途作业，
恢复后服务也处于 ``halted``，需核实文件固定之后的外部事实。

用哪份证据
----------

#. 业务负责人标明系统、流程、业务时次及时区、任务路径和重复轮次或
   实例号。核查同一业务工作是否有多次外部受理，即使尝试号不同也要查。
#. 队列负责人提供原提交方、提交记录、定义代次和 ``attempt_id``，
   关联后端、命名空间、外部作业号以及不可复用的执行身份。本地需核验
   原执行句柄、启动刻度、脚本归属及整个受管进程单元。路径、重试号、
   单独的 PID、sidecar 或 ``FINISHED`` 均不足以证明身份和成功。
#. 从最早未核清边界查到停派后的稳定位置，含跨入项、已经结束的作业和
   回复丢失的请求。不能对应提交序号时查整个相关业务时次及跨入项。
   要求受信来源给出提交方、范围、连续序号、末页、观察时刻及版本。
   缺页、过期、换源、迟到或相互冲突时停止核准。完整覆盖的空集才有意义。
#. 值班人员逐项双向比较外部记录与 v3 内的在途、原凭据绑定、依赖和
   实际占用。凭据只在私有环境核对。监控缓存、服务日志和文件时间供排查。
   新服务会话不改变原作业身份。仅允许能通过原绑定核验的 child 回报。
#. 获授权的运维人员按当前会话和修订处置单项，记录操作者、操作编号、
   证据引用和前后结果。所有差异已清、保存可靠、提交权唯一后才能核准。
   核准后仍保持暂停，复核无新变化后再显式恢复，检查首次派生与占用。
   已核实的存活作业可带原占用继续。再次启动或证据变化后重新核对。

三种值班判断
------------

.. list-table::
   :header-rows: 1

   * - 文件与外部事实
     - 停在哪一步
     - 谁能推进
   * - R04。旧主文件中 A 排队，文件固定后外部已接收 A，尚无 Init。
     - 挡住 A 和竞争者 B。拒绝无绑定回报，不补造尝试、口令或占用。
     - 队列负责人找回绑定。用含原身份的可信文件重启并复核，或等真实终结，
       由业务负责人核定同一实例和结果，再授权单叶处置。缺定义或产物不明时继续暂停。
   * - R07。文件中 A 仍 active，实际已正常退出，完成回报在保存之后生效。
     - 核对原尝试、回报、退出和所需产物之前保留名额。不得重新运行 A。
     - 队列和业务负责人分别核实退出与结果。授权人员对原尝试登记终态一次，
       查父状态、占用和后继，可靠保存后核准。重复或迟报不能再次归还名额。
   * - R10。只有 sidecar、空答复、超时、缺页或过期。
     - 停在完整性检查，零在途也不放行。不得将未知当成未启动。
     - 队列负责人重取带范围和终点的有效证据，再做双向核对。没有完整来源时保持暂停。

业务确认单
----------

以下责任分工用于交接，实际授权以部署配置为准。作业口令不授予管理权。
首轮限受控本地执行器，生产队列、跨主机接管与分布式排他仍需另验。

* **业务负责人待确认** 各类已确认变更可容忍丢失量与时长、必须保留的
  回报和产物、从故障到可查、可提交及积压排空的时限。
* **队列负责人待确认** 历史保留期、跨页一致性、Init 前的绑定、终态及
  子进程证明、可核实的提交权转移方式。
* **运维与授权负责人待确认** 谁可读取证据、逐项处置、核准、发起取消和恢复。
  无法证明权限或覆盖范围时维持暂停。
* **持久性评估 F2** 若需恢复每笔已确认写入，或主文件及备份实测的最早
  未覆盖确认年龄超过业务上限，评估逐笔持久化。业务上限未定时单列实测与
  未知项。默认等待 120 秒只决定周期调度，不能据此承诺丢失上限或恢复时限。

受信本地收据
------------

Linux 隔离演练由服务所有者在 ``connect.yaml`` 指定唯一提交方、整个业务
时次与迭代，以及只受该用户控制的绝对路径。例如

.. code-block:: yaml

   recovery:
     receipt_file: /srv/takler/receipts/window.json
     submitter: local-executor
     scope: forecast-20261220T00Z/iteration-1

配置独立于管理请求。提交方在该用户的 0700 目录内原子发布 0600 文件。
同一用户的其他进程必须可信，摘要仅用于核对内容。没有配置、文件缺失、
权限过宽或来源超时，均保留暂停。不要自行用空文件代替历史。

格式 1 覆盖当前 Linux 启动周期，``source`` 为 ``local``，``submitter``、
``scope`` 要与预配置相符。``boot_id`` 与 CLOCK_BOOTTIME 纳秒
``observed_ns`` 一起用于校验，时效上限 300 秒。``utc_ns`` 供排查。
只有唯一提交方已停止提交才能声明 ``fenced``。``first`` 必须为 1，
``through`` 为完整历史的最后序号。``pages`` 从 1 连续编号
（``number``），最后一页标记 ``last`` 为真，空历史也需要该页。
单页 ``rows`` 最多 256 条，总计最多 32768 条，页面紧凑编码上限
256 KiB，文件上限 16 MiB。

每行以连续 ``seq`` 编号，``path``、``generation``、``attempt`` 和
``ticket`` 绑定提交，``proof`` 引用提交方独立保全的证据摘要。
``event`` 依次为 ``intent``、``accepted``、``started`` 和
``completed``、``failed`` 或 ``terminated`` 之一。仅在所有渠道均
证实未受理且无迟到派生时，允许 ``intent`` 后直接给出
``not_started``。受理起 ``job`` 是十进制 PID，``unit`` 用冒号连接
启动周期 UUID、PID 和启动刻度。此前两字段为空字符串。普通行的
``operation`` 为空字符串。完成证据须包含退出和业务要求的产物验证。
``revision`` 是去掉自身及两个观测时间后按键排序、ASCII 转义、无
多余空白的 JSON 的 SHA-256 小写十六进制值。提交方应保全原历史供复核。

受控本地执行器
--------------

Linux 提交方可另设 ``recovery.cancel_directory`` 为独占 0700 目录的绝对路径。
在服务启动前创建该目录和检查点父目录，两者须为同一服务用户私有。
执行器须亲自创建新会话的进程，保留原始 ``subprocess.Popen`` 对象，
在 ``takler.server.recovery.local.manage`` 上下文内持有 pidfd，并保证所有
子进程留在同一进程组。该组不得主动分离或再把工作交给其他队列。
没有上述保证的 Shell 包装、Orvix 和外部作业不注册此能力。

执行器按绑定摘要查收 ``request``，用 ``reply`` 明确受理或拒绝。
``terminate`` 仅向所持句柄发送 SIGTERM。信号发送、发送成功和退出分别
留证，包装进程退出或信号调用成功均不足以结算。``exited`` 还要核实
整个进程组已退出，随后由提交方校验产物并更新完整收据。服务不执行
客户端提供的命令，不接受其提供的 PID、程序路径或信号。每个绑定的
请求和回复均限写一次。提交方中断时不可重建句柄或重新发送。

该目录另存按业务范围命名的 ``.cancellations`` 摘要。停用提交方后，
把它与处置文件对及全部请求、回复、退出证据一起保全。丢失或回退
任一侧都会阻断接管。若所有独立副本同时丢失，仍须从外部逐项核查。

私有处置记录
------------

配置了本地收据后，服务在检查点旁保留 ``.ops`` 和 ``.ops.pending``。
前者包含起始与最早待核实文件、外部历史的前缀摘要、未决身份、
操作编号及结果引用。后者是先写入的配对摘要，正常运行时也要保留。
目录须为服务用户私有。每份文件均先独占创建、同步再替换，随后同步
目录。两步之间中断、缺少一份、覆盖旧修订或权限不合格均阻断核准。
上限为 4096 次操作、8 MiB。达到限制时停止新增，保留未决项。

停用提交方后同时保全主备、处置文件对、可信收据和原始产物。
记录不一致时检查失败点和两份文件的同批备份，在隔离目录恢复完整
配对并重新核对，切勿改写摘要或删除未决项。更老的文件可以扩大
核对范围。提交方的历史必须覆盖从序号 1 到稳定位置的全部事件。

配对摘要只能发现不一致。两份文件同时丢失或同时回退时，服务无法
单靠本地文件证明哪些请求已发送；须重新查完整外部历史并核查提交权。
缺少可靠结论时保持暂停。每次启动分配新会话，历史结果只供复查，
旧批准不会转交。取样时刻可能因主机校时逆序，不用于缩短序号范围。
节点、原凭据与真实占用始终从 v3 读取。

核对期间允许的操作
------------------

服务保持全局暂停。可以读取状态和监控、暂停服务或节点，也可以接收
仍具原身份和凭据的作业回报。Begin、Run、Resume、Requeue、Force、
FreeDep、Load 和 Replace 会被拦截，包括强制、递归和进程内调用。
手动暂停本身不能替代核对。服务级提前恢复返回 ``33``，保留所有暂停原因。

批量命令按原顺序逐项报告。受保护目标返回 ``14``，路径不存在和格式
错误分别返回 ``10`` 和 ``11``，拒绝项的 ``effect`` 均为 ``none``。
有失败项时批次返回 ``16``。安全暂停可以部分成功，请核对每项的实际
效果。缺少尝试身份的外部作业仅能通过收据核对。

核实一项差异
------------

原尝试继续使用原作业口令和尝试编号。相同作业号的重复 Init 不修改
任务，冲突号不会覆盖原值。核对期间不会按 adopt 策略接管不匹配的
口令。有效的 Event 和 Meter 只允许原尝试写入同一 Flow。真实的
Complete 和 Abort 仍会更新父节点并归还资源，之后的重复上报失效。

* 独立来源证明未启动时，已登记的提交可按 ``not_started`` 处置为
  aborted。旧文件中从未提交的排队任务没有需要清除的尝试。
* 已核实退出后，分别用 ``complete``、``abort`` 或 ``terminate`` 处置
  成功、失败或已终止的作业。后两者都映射到 aborted。证明必须覆盖
  业务要求的产物和报告。不能通过处置发送终止信号。
* 文件中没有尝试时，只有同代次、无迭代歧义、尚未执行的排队叶节点
  才能登记可信终态。保留空尝试、空凭据和零占用。定义缺失、代次不同或
  无法唯一确定结果时，保全证据并寻找正确的恢复文件。

操作记录先保存意图。服务复查后仅更新一个目标，在暂停中发布 v3 并
登记所发布文件的摘要。相同操作编号和输入只返回已有记录。已更新树
但未登记结果时重新检查当前差异。``verify_result`` 表示可用新的
操作编号复核已有终态，不需要重做资源变更。旧会话只能查询历史结果。

核准后仍需显式恢复
------------------

逐页读取同一会话、修订和外部来源版本的全部差异。没有未决项、没有
保存故障并且提交权唯一时，由获授权的操作者提交完整清单标识、修订、
来源版本和新的操作编号。服务在暂停中再次保存，核对发布结果与当前
证据。核准不启动任务。查询历史记录看到 ``approved`` 只说明当时
的决定，当前是否有效要重新查看核对会话。

使用 ``server-resume`` 时服务会再次核对权限和最新证据，通过后才清除
恢复暂停与人工暂停并唤醒调度。核准后再次暂停、相关上报、占用或来源
变动、失去授权、保存故障和重启都会让原核准失效。修复存储并确认成功
保存后重新核对，用新编号核准。只读查询和无相关变化的周期保存不会
单独使核准过期。检查首次派生时应能看到已核实的在途作业仍持有原名额。

操作入口
--------

启用认证后，gRPC 的 ``TaklerRecovery`` 和 HTTP 的 ``POST /v1/recovery/``
子路径都要求 operator 身份。按 :doc:`connect-config` 配置服务和客户端，
网络部署同时启用 TLS。作业口令不能替代 operator 密钥。为审计记录
配置私有文件。记录包含请求者、会话、操作和证据引用及结果，不写入口令、
脚本、原始收据或取消原因正文。凭据轮换后重新读取清单和核准。

.. code-block:: bash

    takler-client-py recovery capabilities
    takler-client-py recovery inspect
    takler-client-py recovery inspect --cursor "$NEXT_CURSOR"
    takler-client-py recovery resolve --session "$SESSION" --revision "$REVISION" \
        --item "$ITEM" --action "$ACTION" --proof "$PROOF" --operation "$REQUEST"
    takler-client-py recovery operation --operation "$REQUEST"
    takler-client-py recovery inspect
    takler-client-py recovery confirm --session "$SESSION" --revision "$REVISION" \
        --manifest "$MANIFEST" --evidence "$EVIDENCE" --operation "$APPROVAL"
    takler-client-py recovery inspect
    takler-client-py server-resume
    takler-client-py server-status

#. 检查 ``access`` 和 ``operations``。服务缺少能力时停止，不退回旧命令。
   每个写操作使用单独的 UUID，发送前记下。省略时客户端会生成编号，
   响应丢失时用错误信息中的 ``operation`` 查询。没有可靠记录时维持暂停。
#. 首页不传游标。仅在 ``next_cursor`` 非空时请求下一页。每页至多
   256 项、256 KiB，游标有效期从首次查询起 60 秒。核对页偏移、总数、
   会话和修订。中途失效须重新读取整份清单。检查文件来源、最早边界、
   ``issues`` 和 ``unresolved``。不能用空页或部分清单确认。
#. 仅对已核实且提供动作的单项使用 ``resolve``。把 ``entries`` 中的
   ``item``、``action``、``evidence`` 分别传给 ``--item``、``--action``、
   ``--proof``。每次处置后重新读取所有页。无需处置时省略此步。
#. 未决数为零后，取最新顶层字段 ``session``、``revision``、``manifest``、
   ``evidence`` 进行 ``confirm``。检查 ``verified`` 和新清单的 ``approved``，
   最后单独恢复并查状态。请求体最大 16 KiB。命令只输出一份 JSON。
   业务拒绝退出 1，损坏回复或内部错误退出 3，无法取得回复退出 4。

Python 使用 ``TaklerServiceClient(...).recovery`` 的 ``capabilities()``、
``inspect(cursor="")``、``resolve(...)``、``confirm(...)`` 和
``operation(request_id)``。写操作的最近编号保存在 ``last_operation``。
未启用认证时，远程只公布能力。只有持有嵌入式服务对象的可信宿主可用
``await server.recovery.local(document)`` 和
``await server.recovery.resume_local()``，前者接收
``takler.protocol.recovery_v1`` 请求模型。宿主入口按进程用户审计，
同样要求可信来源、完整核对与可靠保存。普通网络请求无法选择这个入口。

取消单次执行
------------

先查 ``recovery capabilities``。只有 ``operations`` 含 ``cancel`` 且
``backend`` 为 ``local``，才继续核实受控作业。记下返回的 ``instance``。
从同一份新鲜的 :doc:`/guide/query` 或 :doc:`/guide/monitoring` 视图核对
绝对任务路径、定义代次和尝试 UUID。将它们与提交方的原始绑定逐项比较。
为本次操作生成并保存独立的 UUID。原因不得包含凭据。

.. code-block:: bash

    takler-client-py recovery cancel --instance "$INSTANCE" --path "$TASK_PATH" \
        --generation "$GENERATION" --attempt "$ATTEMPT" \
        --operation "$REQUEST" --reason "withdraw superseded forecast"
    takler-client-py recovery operation --operation "$REQUEST"

Python 使用 ``client.recovery.cancel(instance=..., path=..., generation=...,
attempt=..., operation=..., reason=...)`` 和
``client.recovery.operation(request_id)``。中断后只查原编号。编号绑定
操作者和全部内容。同一目标未决时不能另用编号发送。服务重启后只复查
外部证据，旧请求的发送资格不继承。缺绑定、未核清发送结果或记录损坏时，
核查原作业及提交方，保留占用，不强制释放。

.. list-table::
   :header-rows: 1

   * - ``phase``
     - 下一步
   * - ``registered``
     - 意图已登记，等待核实目标。``not_sent`` 表示未发出。
   * - ``unknown``
     - 外部请求可能已经送达。继续查原操作，不重复发送。
   * - ``accepted``
     - 请求受理，作业可能仍在运行。``verified`` 仍为假。
   * - ``rejected`` / ``conflict``
     - 后端拒绝或证据矛盾。查 ``code`` 和原作业。矛盾保持未决。
   * - ``pending``
     - 等待复核及可靠保存，检查文件系统和证据。
   * - ``settled``
     - ``verified`` 为真。按 ``backend`` 区分未启动 ``not_started``、
       受控终止 ``terminated`` 与自然退出 ``exited``。核对原尝试
       ``state`` 为 ``complete`` 或 ``aborted``，成功时另验业务产物。

登记成功可退出 0。判断作业结果须看上述字段。取消竞争期间，
合法的 ``Complete`` 或 ``Abort`` 得到成功应答，表示回报已记录。
服务要等受管进程组退出并核实结果后才结算名额。合法的 ``Init``、
``Event`` 和 ``Meter`` 仍可到达。程序关闭、停止监控、停止结果等待和
超时都不会主动发出取消请求。已发出的请求不会因客户端离开而被撤回。

只读交接检查
------------

先停止源端派生，保全退出记录和最终保存结果。复制主备、处置文件对及
独立收据到属主独占的目录，文件权限设为 0600。使用隔离副本运行检查。
使用过受控取消的实例还要保留执行器目录，检查时加上
``--cancel-directory "$COPY/controlled"``，复核原件时使用原目录。

先按 :doc:`packages` 复核实际安装和解释器。只有独立核实源端停止及最终
保存成功后才能传入 ``--source-stopped`` 和 ``--final-saved``。这两个开关
记录已核实的事实，检查器不会代为停机或保存。

两个 API 10 构建之间
~~~~~~~~~~~~~~~~~~~~

S5 到 S6 及 S6 到 S5 均用 S6 安装环境中的检查器。``S6_PY`` 指向该环境的
Python。按方向把两份已核实的 ``manifest.json`` 复制为私有目录中的
``source.json`` 与 ``target.json``，保留原件。两份清单须对应相同目标 ABI。
S6 清单在 ``linux-x86_64/<次版本>/``，S5 在 ``rollback/s5/wheels/<次版本>/``。

从独立可信的 ``native/tests/s6-release.json`` 中，按 ``targets`` 下的
次版本与方向分别取得 ``SOURCE_BUILD`` 和 ``TARGET_BUILD``。它们是
两份清单各自的 SHA-256，不能填 Git 提交号、单个 wheel 摘要或总索引摘要。
回切时重新核实来源，并交换两端清单及对应摘要。以下命令假定没有使用受控取消。

.. code-block:: bash

    "$S6_PY" -IB -m takler.server.recovery.handoff --checkpoint "$COPY/state" \
        --receipt-file "$COPY/receipts" --submitter "$SUBMITTER" --scope "$SCOPE" \
        --source-api 10 --target-api 10 \
        --source-manifest "$COPY/source.json" --source-build "$SOURCE_BUILD" \
        --target-manifest "$COPY/target.json" --target-build "$TARGET_BUILD" \
        --source-stopped --final-saved

确认结果中的 ``source_release`` 和 ``target_release`` 与实际方向一致。
缺少任一清单、混用 ABI 或同版冒充跨版均应停止。检查器只读取清单和
交接证据。实际进程加载了哪个文件，须独立确认。

API 9 与 10 之间
~~~~~~~~~~~~~~~~

以下以原生接口 10 回退到 9 为例，升级时交换两个接口号。
``TARGET_BUILD`` 是已核实的目标清单摘要。这条路径只绑定给定的目标构建标识，
不传入源构建和两端清单参数。

.. code-block:: bash

    python -m takler.server.recovery.handoff --checkpoint "$COPY/state" \
        --receipt-file "$COPY/receipts" --submitter "$SUBMITTER" --scope "$SCOPE" \
        --source-api 10 --target-api 9 --target-build "$TARGET_BUILD" \
        --source-stopped --final-saved

复查并保持暂停
~~~~~~~~~~~~~~

``blocked`` 退出 3，禁止交接。``protected_only`` 退出 1，仅允许目标 API 10 在保护下
核查，不授予提交权。``eligible`` 退出 0，表示所检查输入满足交接前提。
检查不会启动或授权目标。保持提交方隔离，对原件重新执行并加上
``--expected "$REVISION"``，使用上次返回的 ``revision``。文件、收据、
进程事实、版本或提交权变化时停止交接并重新核对。原生接口 9 不认识
新的处置记录，未经此检查直接启动旧程序无法获得保护。

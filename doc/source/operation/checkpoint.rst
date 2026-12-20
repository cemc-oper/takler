检查点与恢复
============

takler 服务把整棵节点树的状态定期快照到**检查点文件**，重启后从它恢复，
在途作业因此可以跨重启继续上报。本页说明快照里有什么、写入如何保证
不留下半个文件、启动时的恢复流程与恢复失败时的排查方法。

检查点文件的路径与快照周期的取值优先级（ ``--checkpoint-file`` /
``--checkpoint-interval`` > ``connect.yaml`` 的 ``checkpoint`` 段 >
内置默认）见 :doc:`/operation/connect-config` ；停机时写最终快照的
流程见 :doc:`/operation/deployment` 。

快照内容
--------

检查点文件是一个 JSON 文档，包含五个必需键及一个可选诊断键：

.. list-table::
    :header-rows: 1
    :widths: 22 78

    * - 键
      - 内容
    * - ``format_version``
      - 快照格式版本，当前为 ``3``
    * - ``saved_at``
      - 带时区的保存时间，仅作诊断
    * - ``definition``
      - S1 纯定义文档；不包含运行字段或口令
    * - ``runtime``
      - ``server_state`` 与按节点路径索引的 ``nodes``：状态、当前 attempt、
        limit 占用、repeat/calendar 和触发锁存等；根节点键固定为 ``/``
    * - ``secrets``
      - ``job_passwords`` 映射，仅收录 submitted/active Task，
        每条绑定 ``attempt_id`` 和口令
    * - ``source_address``
      - 可选的历史 host/port，只用于地址诊断，不作为恢复配置

``job_passwords`` 只在 ``secrets`` 中，不能进入定义或查询结果。
当前 ``show`` 使用独立只读投影并脱敏；口令不能写入纯定义文档。

**重启后在途任务为何仍能上报** ：恢复时 submitted / active 任务的状态原样
保留（不会重新排队，也不会重新提交作业）， ``job_passwords`` 中的口令再
写回对应 task。旧作业脚本里注入的 ``TAKLER_PASS`` 因此仍然匹配，目标
task 也仍处在接受上报的状态；服务会先校验快照恢复的 ``attempt_id``，
再进行鉴权与 zombie 判定（见 :doc:`/operation/zombie` ）。complete 与
aborted 任务的口令不持久化；它们已终结，child 上报由身份门禁拒绝。

快照中的历史服务地址（ ``source_address`` ）在恢复时被丢弃，
``TAKLER_HOST`` / ``TAKLER_PORT`` 始终宣告当前进程。快照中的
``server_state`` 则恢复为服务运行状态，其 ``status`` 是独立于节点
状态的 ``running`` 或 ``halted`` ，并带安全的原因摘要与暂停原因集合。
恢复启动会额外加入 ``recovery`` 暂停原因；即使快照记录为 running，
服务开放时也为 halted，需核对外部作业、核准当前清单后使用 ``server-resume``。

原子写与备份文件
----------------

每个获准发布的快照都要完成以下步骤。

#. 按需创建检查点文件的父目录。
#. 在同目录独占创建临时文件，以仅所有者可读写的权限写入并执行文件 ``fsync``。
#. 有旧主文件时，复制并同步备份临时文件。对本进程已同步的私有文件，
   满足条件时可用硬链接。首次恢复选用备份时，保留这份原件直到新主文件成功发布。
#. 将备份临时文件原子替换到 ``takler.check.b``，再将快照临时文件原子替换到 ``takler.check``。没有旧主文件时只替换主文件。
#. 在服务和独立管理器中均同步父目录，成功后才确认本序号已经发布。

主文件和备份由同一路径派生。临时文件与目标位于同一文件系统，
替换时不会向读者暴露半份文件。写入者保留所建临时文件的描述符，
替换与清理前核对设备和文件身份。遇到同名旧临时件不覆盖也不删除。
应当使用单一写入者独占的目录。目录同步失败可能发生在主文件已经替换之后，
需重新核对主备原件，不能据返回值推断落盘字节。掉电时的结果取决于
文件系统与存储设备的持久化语义。

发布前，服务会校验整份待保存快照的结构、引用、在途身份与
limit 占用。若内存状态不能合法恢复，本次保存直接失败，已有主文件和
备份文件都保持原内容；连续校验失败也不会轮换掉有效备份。日志和
``server-status`` 报告安全类别 ``snapshot validation error``，服务加入
``checkpoint_failure`` 暂停原因。应排查近期任务状态或限额引用变更，
修复后等待一次成功保存；暂停期间仍可接收有效 child 上报。

写入失败会记录安全故障类别，清理本次临时件并返回失败。
备份可能已完成本轮轮换，
不能假定两份文件逐字节不变。服务加入 ``checkpoint_failure`` 暂停原因，
阻止新执行，但继续接收有效 child 上报、查询并在下一周期重试。
一次完整成功保存后只清除这一故障原因；人工与恢复暂停仍保留。
单次写入耗时超过配置周期时只记一条 WARNING，不补写。

并发保存按捕获顺序编号，串行发布。先完成的较新快照不会被迟到的
旧视图覆盖；较新快照即使校验失败，也不会让尚未发布的旧视图随后写入。
``server-status`` 返回最近一次成功保存时间；保存失败时
``message`` 提供不含路径和原始异常文本的安全类别。写入成功后清除故障
原因发生在内存中，这次快照仍可能记录故障原因，下一次保存才会持久化清除。

检查点文件、备份文件与临时文件都以仅所有者可读写（ ``0600`` ）创建：
快照含有全部在途作业的一次性口令，在共享登录节点上不能被其他用户读到。

周期快照任务在服务启动的最后一步才创建，且先睡眠一个周期再写第一次，
不会一启动就覆盖刚恢复出来的快照。优雅停机时先取消周期任务、等它已
派出的写入完成，再同步写出**最终快照**。最终保存失败会记录错误，
``takler-server`` 以非零状态退出；只有最终保存成功才能确认关机前内存
状态已写入（ ``SIGKILL`` 没有这一步，见 :doc:`/operation/deployment` ）。

周期与文件位置
--------------

内置默认值为当前工作目录下的 ``takler.check`` 。周期任务先等待 ``120`` 秒，
每次保存结束后再等待一个周期，不是固定墙钟每120秒发布一次。
周期小于 ``10`` 秒（或不合法）被拒绝，记一条 WARNING 并回退到
``120`` 秒——更密的快照会把时间花在序列化节点树上而不是调度上。
相对路径按服务进程的工作目录解析，生产部署应给服务专设工作目录，
见 :doc:`/operation/deployment` 的启动前检查清单。

在线服务先固定一致版本。内建状态交给隔离进程校验、编码和同步临时文件，
由服务进程决定是否发布。最多保留 3 份在途写入，后台预留合计至多
1,536 MiB，每份输出至多 768 MiB。独立工作进程准备超时为 120 秒，
工作者异常退出或超时后，下次保存会重建进程池。扩展注册表使用单个受限线程，
超时后等线程返回再丢弃迟到结果。线程卡住会影响排空，不能承诺 120 秒内停机。

取消调用方的等待不会取消已派出的写入。停机先阻止新的异步写入，
再等已派出的工作结束。保存总耗时与事件循环停顿分别记录。
独立使用 ``CheckpointManager`` 时仍有兼容捕获路径，需要单独测量。

``server-status`` 的 ``last_checkpoint_at`` 是最近成功发布快照的捕获时间，
不是当前状态已经持久化的证明。可将当前时间减去它作为可恢复状态年龄的
诊断值，同时检查时钟差异及保存故障；它不是严格RPO保证。写响应只表示
内存变化，后续尚未进入成功快照的变化可能在崩溃时丢失。没有WAL或持久
写请求去重。可恢复范围、保存与重启实测见 :doc:`checkpoint-costs`。
尚未验收的范围见 :doc:`support-boundaries`。

启动恢复流程
------------

恢复在 ``takler-server`` 启动流程中位于安全校验之后、调度器启动之前，
因此第一次依赖求解看到的就是恢复后的节点树。主、备文件及处置记录
均不存在时，只有未要求恢复的新建服务才能以 running 状态启动。
指定 ``--expect-recovery`` 或 ``--checkpoint-sha256`` 后缺文件会启动失败。

恢复模式依次尝试 **检查点文件 → 备份文件** ：

* 文件不存在：记一条 INFO，进入下一级
* 文件不可读、不是 JSON、缺 ``definition`` 键，或 ``format_version`` 不是当前
  整数版本 ``3``：记一条含路径与原因的 ERROR，进入下一级。缺少版本、
  null、布尔值、浮点数以及旧/未知版本均拒绝；不提供历史格式兼容
* 两级都不可用：记一条 ERROR，并在调度器和传输层启动前拒绝启动

成功恢复时记 INFO，报告 flow、节点和口令数量，并以 halted 状态等待
人工核实。``server-status`` 摘要包含来源、保存时间、是否回退、节点与在途
数量，以及快照状态和生效状态。先在临时树校验全部
节点类型、运行字段、引用、limit 占用和在途口令；任何一项失败都拒绝
整份快照，再尝试备份。不会跳过坏 flow 后报告成功。
``job_passwords`` 必须存在；未知路径、非 task 路径、终态口令条目或
缺失 submitted/active 口令使快照失败，不回显口令值。

恢复放行的前提、证据来源和缺项处置见 :doc:`reconciliation`。

人工核实与继续调度
~~~~~~~~~~~~~~~~~~

恢复后先查询独立的服务状态，再查看任务树。``show`` 根对象的
``server_status`` 与 ``server-status`` 命令一致；查看树中的非根节点时仍可
读到根级服务状态。任务的 ``attempt_id``、``task_id``（RID）、提交/开始/结束时间、
失败原因和本轮 job/jobout/orvix 文件引用是当前运行诊断字段。没有当前
attempt 时为 ``null``；RID 未知时也为 ``null``。TUI 信息页将其显示为
``none`` / ``unknown``，底栏在选中任何节点时都显示独立的服务状态。
文件引用只在查询权限允许且未被参数脱敏规则遮蔽时展示。

先用 ``takler-client-py server-status`` 和 ``takler-client-py show --show-all``
查看状态。恢复可能选用较早的备份，不应把 ``queued`` 当作从未提交。
恢复保护期间不能使用 ``force`` 或 ``requeue`` 修正任务。保留原作业的
上报通道，凭据与尝试均须匹配，见 :doc:`/operation/zombie`。

按 :doc:`reconciliation` 的步骤读取完整清单、处置可核实的差异并核准。
缺少依据、核准过期或保存失败时 ``server-resume`` 返回 33，保留暂停。
写命令丢失回复时先查操作编号和当前状态，不要盲目重发。

根级属性恢复
~~~~~~~~~~~~

恢复保留原 Bunch 对象，恢复根名称、用户参数（含 null）、状态、默认状态、
触发器、事件、标尺、limit/in-limit、repeat 和 time 的已存储值。
根参数仍由 flow 和子节点继承；这些存储字段的往返不代表根调度属性能控制全部 flow。
``trigger_free`` / ``complete_trigger_free`` 保存 free-dep 的运行效果，
v3 必须显式保存这两个字段及完成触发锁存；缺失时拒绝恢复。

checkpoint 恢复保留当前 ``server_config`` 对象及部署配置，从快照恢复
``server_state``；不使用快照旧值替换 host/port 或当前 TLS/auth 等配置。
定义中 ``TAKLER_HOST`` / ``TAKLER_PORT`` 用户覆盖项不合法，
使任务继承当前服务地址；显式用户 ``TAKLER_HOME`` 和其他业务参数保持原值。
独立 ``Bunch.from_dict`` 没有在线部署上下文，恢复字典中的
``server_config`` 和 ``server_state`` 。

在途口令完整性在提交临时树之前强制校验，不因关闭认证而跳过。
恢复之后还会进行地址诊断：

* **地址一致性校验** ：比较快照记录的服务地址与本次启动地址。一致记
  INFO ；不一致但没有在途任务记 WARNING （把空闲服务迁到另一台机器是
  常规操作）；不一致且仍有 submitted / active 任务记 ERROR ，列出两组
  地址与全部受影响任务的路径——这些在途作业的作业脚本里写死了旧地址，
  上报会一直重试到失败。该前提的完整说明见 :doc:`/operation/deployment`
  的选项表注记，恢复后的表现见 :doc:`/tutorial/advanced-topics/restart`

自定义 Task 的恢复要求
----------------------

恢复只使用启动代码注册的稳定 ``type_id``。扩展必须提供定义 schema、
构造器、定义导出器及运行状态 schema/读写 codec，见 :doc:`/develop/extending`。
输入不能触发动态模块导入；未知类型使整份快照失败。版本 1 不再读取，
没有别名或转换器。

发给他人分析前的脱敏
--------------------

``secrets.job_passwords`` 保存着全部在途作业的一次性口令，文件权限也因此收紧
为 ``0600`` 。需要把快照发给他人分析时，先删掉整个 ``secrets`` 对象：

.. code-block:: bash

    jq 'del(.secrets)' takler.check > takler.check.shared

恢复失败时怎么查
----------------

恢复过程的所有结论都在日志里（控制台或 ``TAKLER_LOG_FILE`` 指定的文件，
见 :doc:`/operation/deployment` ），按以下记录定位：

* ``failed to parse checkpoint file ...`` ：某级文件不可用，原因在
  同一行（不是 JSON 、缺 ``definition`` 键、版本过新等），服务已进入回退链
  的下一级
* ``could not restore from the checkpoint file ... nor from the backup
  file`` ：两级都失败，服务拒绝启动；应先修复或找回完整快照
* ``failed to restore the bunch ...``：整份快照未通过类型、字段或引用校验，
  原在线树保持不变，继续尝试备份
* ``restored N flow(s) and M node(s)`` 与 ``recovered the job password
  of K task(s)`` ：恢复成功，把数字与预期对比即可确认完整性
* ``checkpoint server address differs ...`` ：地址不一致的分级记录，
  出现 ERROR 说明有在途任务的上报会失败，需决定是否以旧地址重启

测量一次保存与读回
------------------

嵌入式服务可以在启动前给管理器设置 ``CheckpointTrace``。默认关闭。
每个管理器和每次进程启动使用不同的非敏感运行编号。例中 ``manager``
是宿主已有的 ``CheckpointManager`` 实例。在事件循环内执行保存，等后台
写入结束后再从内存导出观测记录。

.. code-block:: python

    from takler.server.checkpoint import CheckpointTrace

    trace = CheckpointTrace("local-save-01")
    manager.trace = trace
    ok = await manager.write_checkpoint_async()
    sample = trace.snapshot()

构造时传 ``trace=trace`` 也能测量 ``restore()``。观测器不改文件格式，
不采集节点值、文件路径或口令。默认最多保留 100,000 个时间点。
``dropped`` 非零或缺少结束点时不能把记录当作完整测量。主动中断和
工作进程异常退出可能只留下部分记录。主机被强制终止前需要由独立
观察者取走已完成的记录。

* 以 ``run`` 和 ``sequence`` 关联时间点。还未预留序号的拒绝与启动读回
  用序号 0。``entry`` 为同步、异步、处置保存或启动读回，最终停机保存的
  ``request.final`` 为真。``pin`` 到 ``pinned`` 包含索引刷新与版本固定。
  同时记录原生树提交序号、公开修订、私有版本与取样时间。无调度器
  的兼容入口改为在调用线程 ``capture`` 和 ``encode_document``。
* 同机跨进程相减使用 ``monotonic_ns``。Linux 另采 ``raw_ns``（``CLOCK_MONOTONIC_RAW``）和 ``boot_ns``（``CLOCK_BOOTTIME``），与投放记录比较时须选同一时钟。``process_cpu_ns`` 仅在同一
  PID 内比较，``thread_cpu_ns`` 还要求相同 TID。内存是进程累计峰值
  字节数。``input_blocks`` 和 ``output_blocks`` 为系统资源计数，
  包含同进程其他活动。文件输出字节另取 ``flush.output_bytes``。
* ``process_pool.cold`` 表示新建进程池，结合 ``prepare.pid`` 核实复用。
  ``pack`` 到 ``packed`` 包含压缩。``packed`` 到 ``unpack`` 包含传输和
  可能重叠的启动、排队开销，不能再次累加启动时长。扩展注册表走
  ``thread_submit``，同步写入走 ``inline``。流式编码包含缓冲写入。
  文件同步、备份、主文件替换、目录同步单列。
* 固定版本的 ``validated.validation`` 报告实际采用的解析策略。
  ``validated_rows`` 是本次运行态建模次数，``reused_rows`` 是复用次数，
  两者相加是本次校验的节点数。``python`` 逐行解析。``reuse`` 仅对
  纯内置树在单次准备内保留最近 128 条、每条至多 4 KiB 的完全相同字节
  及其校验结果。带尝试身份或凭据的行单独校验。定义、引用、代次、
  资源和身份在每次保存时仍按整树核对。注册扩展即走全量校验。
  校验失败会终止本次准备。
* ``loop`` 和 ``loop_done`` 记录后台任务期间事件循环回调实际间隔，
  定时目标为 50 毫秒，最后一段可短于该目标。``caller_cancelled`` 只表示
  调用方离开。核对 ``outcome.published`` 以及文件实际内容，旧序号
  返回成功也可能只有新序号完成发布。
* 启动按候选文件分别检查 ``read_candidate``、``decode`` 和
  ``reconstruct``，以 ``selected`` 确认来源。回环端口可查、外部事实
  核实和显式恢复还需独立计时，见 :doc:`reconciliation`。

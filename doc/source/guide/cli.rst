命令行参考
==========

takler 提供两个命令行客户端，与服务通讯的协议、地址解析规则和退出码
完全一致，同一份作业脚本可以混用两者：

``takler_client``
    Go 实现的独立二进制，来自单独的 `takler-client
    <https://github.com/cemc-oper/takler-client>`_ 仓库，按该仓库的
    说明构建安装。

``takler-client-py``
    Python 实现，随 ``pip install takler`` 一并安装，即
    ``takler.client.cli`` 模块的入口（ ``python -m takler.client``
    等价）。

命令分三组： **child 命令** 在作业脚本内上报任务状态（用法见
:doc:`/guide/task-script` ）， **控制命令** 改变节点或 flow 的状态，
**查询命令** 读取服务状态。本页逐条列出全部命令与选项，并说明地址
解析与退出码——作业脚本只能用退出码判断成败（配合 ``set -e`` ），
stderr 固定为一行诊断信息，绝不出现 Python traceback 。

地址解析
--------

两个客户端按完全相同的优先级确定服务地址（高优先级覆盖低优先级，
host 与 port 各自独立解析）：

1. 命令行选项 ``--host`` / ``--port``
2. 环境变量 ``TAKLER_CONNECT_FILE`` 指向的 ``connect.yaml``
   （取其中 ``server.address`` 段）
3. 环境变量 ``TAKLER_HOST`` / ``TAKLER_PORT``
4. 内置默认 ``localhost:33083``

``connect.yaml`` 同时还提供 TLS 与鉴权设置（客户端读取其
``security`` 段），完整字段说明见 :doc:`/operation/security` 。

退出码
------

.. list-table::
    :header-rows: 1
    :widths: 12 88

    * - 退出码
      - 含义
    * - ``0``
      - 成功。child 命令在 ``NO_TAKLER`` 已设置时短路并打印一行提示，
        也以 ``0`` 退出
    * - ``1``
      - 请求本身不被接受：节点不存在、节点路径格式错误、取值不支持、
        触发器表达式语法错误、鉴权拒绝等
    * - ``2``
      - 命令行用法错误，例如必填参数缺失
    * - ``3``
      - 服务端执行失败（如作业提交失败、僵尸检测拒绝上报），或服务
        返回了客户端无法解析的响应
    * - ``4``
      - 重试窗口（Retry Window）耗尽仍无法连上服务

失败时 stderr 恰好一行：服务端拒绝是 ``错误分类名: 服务端消息`` ，
客户端本地失败是 ``异常类型名: 描述`` 。未预期异常的 traceback 只写入
日志文件（配置 ``TAKLER_LOG_FILE`` 时），不会出现在 stderr 。
调用位置保留文件名、行号和函数名。权限不足时请核对凭据和命令权限，
上报身份失效时先确认当前执行实例，服务暂停时先查看 ``server-status`` 。
不要把凭据放在节点名、命令行或自定义异常文本中。

TLS 与鉴权
----------

启用 TLS 或鉴权（ ``auth_mode: enabled`` ）后，客户端按「命令行选项
> 环境变量 > ``connect.yaml`` 的 ``security`` 段」的优先级解析三个
设置，详见 :doc:`/operation/security` ：

.. list-table::
    :header-rows: 1
    :widths: 34 30 36

    * - 环境变量
      - ``connect.yaml`` 字段
      - ``takler_client`` 选项
    * - ``TAKLER_TLS_CA_FILE``
      - ``security.ca_file``
      - ``--tls-ca``
    * - ``TAKLER_TLS_SERVER_NAME``
      - ``security.server_name``
      - ``--tls-server-name``
    * - ``TAKLER_SECRET_FILE``
      - ``security.operator_secret_file``
      - ``--secret-file``

注意 ``takler-client-py`` **没有** 对应的命令行选项，只能使用前两级
来源。

.. note::

    ``takler-client-py`` 基于 gRPC Python 实现，解析非 IP 主机名失败
    时（报错形如 ``DNS resolution failed`` ）需设置
    ``GRPC_DNS_RESOLVER=native`` ；Go 实现的 ``takler_client`` 不受
    此影响。

child 命令
----------

仅供作业脚本内部使用，把任务状态或属性变化上报给服务。所有 child
命令遵循同一约定：

* ``--node-path`` 省略时取环境变量 ``TAKLER_NAME`` （作业文件中已
  导出，通常无需显式给出）
* ``--attempt-id`` 省略时取 ``TAKLER_ATTEMPT_ID`` ；缺失或非法 UUID
  在客户端拒绝（退出码 ``1`` ）
* ``event`` / ``meter`` 的 ``--source-task-path`` 标识上报者 Task，
  省略时依次取 ``TAKLER_NAME`` 与目标 Task 路径；源与目标须在同一 Flow
* 上报凭据从环境变量 ``TAKLER_PASS`` 读取（启用鉴权时服务端校验，
  见 :doc:`/guide/job-management` 与 :doc:`/operation/security` ）
* 环境变量 ``NO_TAKLER`` 已设置时立即成功返回，不发起任何网络
  请求——这让同一份脚本可以脱离服务单独调试（见
  :doc:`/guide/task-script` ）

``init``
~~~~~~~~

把任务标记为 ``active`` ，通常由 ``head.takler`` 调用。

.. list-table::
    :widths: 24 76

    * - ``--task-id``
      - 本次运行的作业标识，作业脚本中取 ``$TAKLER_RID`` （必填）
    * - ``--node-path``
      - 节点路径，缺省取 ``TAKLER_NAME``
    * - ``--attempt-id``
      - 当前任务执行身份，缺省取 ``TAKLER_ATTEMPT_ID``
    * - ``--host`` / ``--port``
      - 服务地址，按「地址解析」一节回退

``complete``
~~~~~~~~~~~~

把任务标记为 ``complete`` ，通常由 ``tail.takler`` 调用。选项为
``--node-path`` 、 ``--attempt-id`` 、 ``--host`` 、 ``--port`` ，含义同上。

``abort``
~~~~~~~~~

把任务标记为 ``aborted`` 并记录中止原因，通常由 ``head.takler``
安装的错误 trap 调用。在 ``complete`` 的选项之外另有
``--reason`` （中止原因文本，缺省为空串）。

``event``
~~~~~~~~~

把任务上的指定 event 置为 set （触发依赖该 event 的下游节点）。
在 ``complete`` 的选项之外另有 ``--event-name`` （必填）和
``--source-task-path`` （上报者 Task）。事件与
meter 的入门示例见 :doc:`/tutorial/going-further/meters` 。

``meter``
~~~~~~~~~

把任务上的指定 meter 更新为给定取值，取值越界会被服务端拒绝
（退出码 ``1`` ）。在 ``complete`` 的选项之外另有
``--meter-name`` 与 ``--meter-value`` （均必填），以及
``--source-task-path`` （上报者 Task）。

控制命令
--------

控制命令接受一个或多个节点路径作为位置参数，多数要求节点所属的
flow 已经 ``begin`` 。

``requeue``
~~~~~~~~~~~

::

    takler-client-py requeue [OPTIONS] NODE_PATH...

把节点重置回排队状态（ ``default_node_status`` ，缺省为
``queued`` ），容器与 flow 还会级联重置整棵子树：子孙任务重新
排队、事件重置回 clear 、 meter 归零、 ``try_no`` 清零、 repeat
回到起始值。仅选项 ``--host`` / ``--port`` 。对尚未 ``begin`` 的
flow 执行会被拒绝（退出码 ``1`` ）。

``suspend`` / ``resume``
~~~~~~~~~~~~~~~~~~~~~~~~

::

    takler-client-py suspend [OPTIONS] NODE_PATH...
    takler-client-py resume  [OPTIONS] NODE_PATH...

挂起节点及其整棵子树（不再创建新作业，已在运行的作业不受影响），
或解除挂起。仅选项 ``--host`` / ``--port`` 。

``run``
~~~~~~~

::

    takler-client-py run [--force / --no-force] NODE_PATH...

立即运行任务节点，无视其依赖是否满足；任务已处于 ``submitted``
或 ``active`` 时不重复启动，除非加 ``--force`` 强制再运行一次。

``force``
~~~~~~~~~

**Python 与 Go 客户端均提供。**

::

    takler-client-py force [--recursive / --no-recursive] STATE VARIABLE_PATH...

无视节点当前状态，直接把它置为 ``STATE`` （ ``queued`` 、
``submitted`` 、 ``active`` 、 ``complete`` 、 ``aborted`` 、
``unknown`` 之一）。 ``--recursive`` （缺省开）把同一状态下沉到全部
子孙节点。这是修复卡死工作流的兜底手段，请谨慎使用。

``free-dep``
~~~~~~~~~~~~

**Python 与 Go 客户端均提供。**

::

    takler-client-py free-dep --dep-type {all,time,trigger} NODE_PATH...

解除节点的依赖： ``time`` 解除时间依赖， ``trigger`` 解除触发器依
赖， ``all`` 两者皆解除。 ``--dep-type`` 请**显式给出**——省略时
Python 客户端发出的默认值不合法，服务端会以 unsupported value 拒绝
（退出码 ``1`` ）。Go 客户端默认 ``--dep-type all``。

``load``
~~~~~~~~

Python 与 Go 客户端均提供。

::

    takler-client-py load [--flow-type json] FLOW_FILE_PATH

把文件中的 flow 定义加载进服务的 bunch 。目前 ``--flow-type``
仅支持 ``json``：``export_definition`` 导出的版本 1 DefinitionDocument，
root 必须为单个 Flow。同名已存在返回 flow_state（flag=14），非法定义返回
invalid_request（flag=15）；两种失败均非零退出且旧树不变。
成功加载后需显式 ``begin``。Go 客户端支持相同文件与命令语义。

``replace``
~~~~~~~~~~~

.. code-block:: console

   takler-client-py replace /forecast forecast.json
   takler_client replace /forecast forecast.json

以 UTF-8 DefinitionDocument 替换已有单个 Flow。目标必须是规范绝对路径，
文件内名称必须匹配；Bunch、多 Flow 包和运行态数据均不接受。
需 operator 凭据；旧 Flow 或任意后代为 active/submitted、资源仍被占用
或提交前目标身份变化会阻止替换，
没有 force 绕过选项。成功后自动 begin，保留旧 Flow 自身暂停状态。
返回 ``flow replaced in memory; checkpoint pending`` 只承诺内存换入，
不承诺 checkpoint 已落盘；周期保存前崩溃可能丢失本次替换。命令固定发送一次；网络失败后先查询服务端状态。

``begin``
~~~~~~~~~

**Python 与 Go 客户端均提供。**

::

    takler-client-py begin [--force] [FLOW_NAME]

启动 flow 的日历时钟并重置节点树，工作流由此开始运转。省略
``FLOW_NAME`` 表示 begin 全部 flow ；对已 begin 的 flow 再次执行
需要 ``--force`` 。

查询命令
--------

``show``
~~~~~~~~

::

    takler-client-py show [--show-trigger / --no-show-trigger]
                          [--scope PATH | --flow NAME] [--depth N]
                          [--show-parameter / --no-show-parameter]
                          [--show-limit / --no-show-limit]
                          [--show-event / --no-show-event]
                          [--show-meter / --no-show-meter]
                          [--show-all / --no-show-all]

默认分批读取并打印 bunch 摘要； ``--scope`` 、 ``--flow`` 和
``--depth`` 限定读取范围与相对深度。limit、event、meter、trigger 和
parameter 缺省不显示；显式启用时对所选节点实时读取详情，
``--show-all`` 等价于全部打开（覆盖其余详情开关）。详情有自己的采样时点，
不能视为初始摘要的同一时刻状态。树中各属性的含义见
:doc:`/guide/attributes/index` ；分页、资源预算及失败处理见
:doc:`/guide/query` 。

``sync``
~~~~~~~~

::

    takler-client-py sync [--scope PATH | --flow NAME] [--depth N]
                          [--polls N] [--interval SECONDS]
    takler_client sync [--scope PATH | --flow NAME] [--depth N]
                       [--polls N] [--interval DURATION]

先读完整摘要，再按 ``--polls`` 次数读取 revision 增量；默认一次，
后续两次读取之间由 ``--interval`` 指定，Python 使用秒数，Go 使用 ``1s``
等时长；默认一秒。完整批次校验
成功后才推进水位，reset 或局部结构失效会重读所选范围。只在全部读取
成功后打印最终摘要及 revision/session；当前进程结束后不保存缓存。
只有 TUI 的旧查询兼容视图按这种方式同步。默认的完整读者见 :doc:`monitoring`。

``snapshot``
~~~~~~~~~~~~

**Python 与 Go 客户端均提供。**

::

    takler-client-py snapshot [--scope PATH] [--depth N]
                              [--fields GROUPS] [--stream]
    takler_client snapshot [--scope PATH] [--depth N]
                           [--fields GROUPS] [--stream]

读取同一固定状态版本的公开摘要和所选详情组。``--scope`` 默认为根 ``/``；
``--depth`` 是相对范围根的深度。``--fields`` 是逗号分隔的字段组，默认
``summary,definition,parameters,runtime,artifacts,service``。默认输出一个按
路径索引的结构化 JSON；``--stream`` 逐行输出节点和最终完成证明，适用于
超出组装内存预算的树。只有出现最后的 ``complete`` 记录且摘要校验通过，
结果才完整。大字段以同版本分块传输并由客户端校验。此接口只包含公开查询
数据和文件引用，不能用作 checkpoint 恢复输入；实时 ``show`` 详情仍独立采样。

``ping``
~~~~~~~~

检查服务可达性并打印往返耗时，退出码遵循上表——服务不可达时退出
码为 ``4`` ，适合作为健康检查接入监控。

``coroutine``
~~~~~~~~~~~~~

**Python 与 Go 客户端均提供。** 打印服务进程当前的协程列表，供
调试使用。

``server-status`` / ``server-halt`` / ``server-resume``
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Python 与 Go 客户端均提供。三个命令接受 ``--host``、``--port``，
返回服务状态、原因、halt causes、最近成功保存时间及恢复摘要。保存失败时
``message`` 给出安全故障类别。查询需要 operator 凭据；halt 增加
``manual`` 原因。恢复保护期间应先用 ``takler-client-py recovery inspect``
读取差异并核准，见 :doc:`/operation/reconciliation`。此时只有获授权且
通过复查的 resume 才能清除 ``manual`` 和 ``recovery`` 原因。
若仍有 ``checkpoint_failure``，resume 返回 ``server_halted`` (33)，退出码为 1。
写操作仅调用一次，响应丢失后应先查询状态。成功只表示内存状态已改变。

``recovery``
~~~~~~~~~~~~

::

    takler-client-py recovery capabilities
    takler-client-py recovery inspect [--cursor CURSOR]
    takler-client-py recovery resolve --session UUID --revision HASH --item HASH
        --action ACTION --proof HASH [--operation UUID]
    takler-client-py recovery confirm --session UUID --revision HASH --manifest HASH
        --evidence HASH [--operation UUID]
    takler-client-py recovery cancel --instance UUID --path TASK_PATH
        --generation UUID --attempt UUID --reason TEXT [--operation UUID]
    takler-client-py recovery operation --operation UUID

命令接受 ``--host`` 与 ``--port``。先确认目标支持所需操作，逐页核对到
``next_cursor`` 为空。处置时传单项的证据，核准时传全量清单的证据。
取消前确认 ``backend`` 为 ``local`` 且 ``operations`` 包含 ``cancel``。
从能力响应取得实例 UUID，核对绝对任务路径、定义世代和原尝试编号。
原因不得含凭据。受理后仍须核查进程终态和名额，不能据此立即重提。
每次写操作使用独立请求编号，响应丢失后按原编号查询。成功核准仍保持暂停。
操作顺序与本地接口见 :doc:`/operation/reconciliation`。

两个客户端的差异
----------------

==================  ===================================  ===================================
                    ``takler_client`` (Go)               ``takler-client-py`` (Python)
==================  ===================================  ===================================
child 命令          init / complete / abort /            相同
                    event / meter
控制命令            requeue / suspend / resume / run /   相同
                    force / free-dep / load / replace /
                    begin / server-halt / server-resume
查询命令            show / sync / ping / coroutine /     相同（show 的显示方式不同）
                    server-status
TLS / 鉴权选项      全部子命令接受 ``--tls-ca`` /        无命令行选项，只用环境变量与
                    ``--tls-server-name`` /              ``connect.yaml``
                    ``--secret-file``
安装方式            单独构建的 Go 二进制                 随 ``pip install takler`` 安装
==================  ===================================  ===================================

协议语义、地址解析、退出码、 ``TAKLER_NAME`` / ``TAKLER_ATTEMPT_ID`` /
``TAKLER_PASS`` /
``NO_TAKLER`` 约定在两者间完全一致，作业脚本写成哪种都能运行。

批量控制结果
------------

requeue、suspend、resume、run、force、free-dep 按输入顺序逐项解析执行，
重复路径和父子重叠不合并。无效目标或执行异常不会阻止后续目标，成功项不回滚。
begin 不指定名称时，按调用开始时的 flow 名称快照逐项执行。

两客户端在 stdout 输出每项 index、target、错误分类及 effect，然后输出汇总。
任一项失败，整体返回 batch_failed（16），stderr 输出错误摘要，退出码为 1。
none 表示无变更，applied 表示同步操作成功，partial 表示已知部分变更，
unknown 表示无法可靠判断副作用。run 成功不承诺外部作业最终成功。
这七种命令在 HTTP/gRPC 上均不自动重试；连接中断时结果可能未知，
重新执行可能重复提交或重置状态。

重试范围
--------

只有 ``ping``、``show``、``sync``、``coroutine`` 等只读查询可按
``TAKLER_TIMEOUT`` 对瞬时网络失败重试。
所有变更命令（含 child、load、replace）在 HTTP/gRPC 下均只发送一次。
网络失败不能证明变更未发生；收到 outcome unknown 时先查询状态再决定是否重发。
TLS/配置错误、非法响应及业务失败不重试。大树初始捕获遇到状态变化时
可返回 ``resource_exhausted``；CLI 不自动重试这类业务失败，需重试
完整 ``show`` 或缩小 ``--scope``。TUI 的兼容视图按摘要 revision 更新，
在结构失效或 reset 后重取范围。完整监控有独立的重连和预算规则，
见 :doc:`monitoring`。这两个读取入口均不代替失去写回执后的对账。

安全查询视图
------------

``show`` 先取得 QueryDocument v1 紧凑摘要，再按选项读取详情并输出
展示文本；它不输出可用于恢复的完整节点树。Python CLI 和 TUI 不根据
``type_id``、``module``、``class`` 或 ``class_type`` 导入插件，也不重建
可执行节点。未知执行类型仍可展示名称、路径和状态；任务菜单按服务端的
``node_kind`` 决定是否显示 Run，操作仍通过节点路径发送给服务端。
Go CLI 同样分页读取摘要，显式详情选项才读取对应字段。

服务端输出根用户参数、安全的 ``generated_parameters`` 和节点级
``redacted_parameters``。参数继承依次查询本节点 user、generated、逐级父节点，
最后查询根 user 和服务器 generated。null 和脱敏值都会占据优先级，不回退到
祖先同名值。查询不会更新生成参数、触发 repeat 或加载执行对象。

部署配置可扩充脱敏参数名称（大小写不敏感）：

.. code-block:: yaml

   security:
     query_redacted_parameters:
       - BUSINESS_TOKEN
       - API_KEY

内置敏感名称 ``TAKLER_PASS``、``TAKLER_SECRET``、``job_password``、
``operator_secret``、``takler-pass``、``takler-secret`` 始终受保护，不能通过
配置移除。值显示为 ``<redacted>``，并在 ``redacted_parameters`` 中列出名称，
以区别真实字符串值。客户端对内置名称再次防御性脱敏。
查询投影不导出插件私有字段、执行凭据或完整部署配置，不可用作定义或恢复输入。
用户业务参数的其它机密名称需要部署者显式配置。

旧 ``show`` 在本机 10k 完成态合成树产生约 7.85 MB 单消息，
超过 gRPC 默认 4 MiB 接收限额。现行分页摘要在 100k 完成态合成树
经 49 页完整读取，合计约 11.04 MB；捕获冲突可能要求重新读取。
这不是业务生产
容量或可运行队列的保证；实际部署仍需按自身树形、活跃比例和网络
配置复测。详情与摘要的时点、分页和版本限制见 :doc:`/guide/query`。

定义文件的格式、导出示例、受信任类型注册及恢复边界见
:doc:`/develop/definition`。当前不提供跨重启请求去重或提交 exactly-once；
变更请求只发送一次不代表响应丢失后可以安全重发。

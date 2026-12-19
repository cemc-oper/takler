持续监控同一版本的公开状态
==========================

选择读取方式时，先确定要看哪些字段、是否需要同一时刻的值、读完后是否继续跟踪。

.. list-table::
   :header-rows: 1
   :widths: 31 32 37

   * - 需求
     - 入口
     - 可以据此判断什么
   * - 快速定位节点
     - ``show``、``sync``
     - 摘要和它的变化。额外详情有独立采样时间
   * - 保存一次完整的公开视图
     - ``snapshot --stream``
     - 所选字段在同一版本的值。核对末尾完成证明和退出码
   * - 持续跟踪整棵树或子树
     - ``takler-tui``、Python ``open_monitor``、Go ``OpenMonitor``
     - 同一版本的公开字段、作用域上下文和最近一次检查依据
   * - 等指定分支得到结果
     - Python ``wait_for_result``
     - 同一目标的成功、确定失败、观察超时或中断。见 :doc:`results`

``show``、``sync`` 和 ``snapshot`` 的具体用法见 :doc:`query`。完整监控使用独立的 Monitor v1 读者。
启用鉴权时需要运维凭据。它只读取允许公开的信息，包括脱敏标记，不包含
作业密码、可恢复的调度器对象或远程文件内容。监控正常也不能代替核对外部作业和业务产物。

第一次试读
----------

在仓库根目录、已激活的客户端环境中运行。以下命令假定本地 gRPC
监听 33083。最小的升级检查可以直接读根，空服务也应返回根节点。

.. code-block:: bash

   python doc/examples/monitoring/observe.py --scope /
   python doc/examples/monitoring/observe.py --scope /test
   takler-tui --host 127.0.0.1 --port 33083 --scope /test

后两行需要已有的 ``/test``。脚本默认连接 ``127.0.0.1:33083``，地址和
传输由 ``--host``、``--port``、``--transport`` 显式选择。要用 HTTP，
安装 ``takler[http]``，指定 ``--transport http`` 和服务的 HTTP 端口。
脚本沿用 Python 客户端的 TLS 与密钥环境变量，不自动加载连接文件。
TUI 的配置方式见 :doc:`tui`。若尚未启动服务，可先独立运行 :doc:`results`
中的本机例子。

首行 ``current /test 42 17 …`` 中的两个数字分别是树版本和观察序号，
末尾是服务的 ``as_of``。下一行给出节点数和字段组。脚本在读完后主动
关闭会话。监控探测失败时退出码为 4，不能把空输出当作空树。

.. literalinclude:: /../examples/monitoring/observe.py
   :language: python
   :start-at: import time
   :end-before: def observe(

读者怎样工作
------------

``open_monitor()`` 立即启动独立连接和工作线程。用 ``with`` 管理读者，
无需先打开命令通道。已调用 ``client.start()`` 的程序仍需单独关闭命令通道。
在异步服务内使用同步阻塞方法时，请用 ``asyncio.to_thread`` 避免阻塞服务循环。

* ``scope_path`` 默认为 ``/``，``depth=None`` 包含全部后代，``depth=0``
  只取选定的根。范围外参数来源见 ``view.ancestor_context``。
  ``view.parameters(path)`` 按本版本的作用域解析继承值。
  空串、零、空值和已脱敏的值都可能遮蔽更上层的同名参数。
* 默认字段依次为 ``summary``、``definition``、``parameters``、``runtime``、
  ``artifacts``、``service``。自选字段时把 ``summary`` 放在首位且不重复。
  缺少某组代表没有请求该组。``view.get(path)`` 返回不可变节点，
  ``node.groups`` 给出独立副本。``view.service`` 提供所选视图的服务信息。
* 首读校验全部页、分块、身份、结构和完成证明后才整体安装。
  后续轮询合并变化，可能越过中间版本。用 ``reader.snapshot()`` 一次取得
  匹配的状态和视图。``receiving`` 表示目标批次仍在传输，期间可见的旧版本
  不含半批变化。``confirming`` 已本地安装，仍在等待服务确认。
  需要确认结果时检查 ``current``、``stale`` 和目标身份。
* ``reader.wait_ready(timeout=30)`` 等待本地安装。``reader.wait_next(old, timeout=30)``
  等待新安装，可能跨越服务重启。``wait_until(session_id, position, timeout=30)``
  在指定实例内等到两个版本分量均达到目标且得到确认。``request_refresh()`` 合并额外刷新请求，
  ``refresh(timeout=30)`` 等待一次请求之后启动的检查，即使数据没有变化也会返回。
  ``on_update(status, view)`` 在工作线程内执行。通知主线程后尽快返回，
  及时丢弃旧视图，避免消费速度落后时积压整棵树。
* ``pause()`` 释放读者并把已显示的内容标为陈旧。暂停期间可以单次刷新，
  ``resume()`` 重新取基线。退出上下文或显式 ``close()`` 回收会话。
  这些动作都不会改变服务的调度开关。

判读等待原因
------------

先核对服务实例 ``session_id``、选择范围和字段，再比较
``position.tree`` 与 ``position.observation``。两个分量都达到目标才算追上。
同一树版本下，提交容量或最近检查依据也可能变化。服务重启后重新取基线。
同一路径的定义代次或尝试变化后，旧文件引用和旧结论均需撤下。

``view.scope_guard``、节点暂停状态和服务暂停原因描述当前限制。
``node.last_check`` 是调度器上次检查留下的依据，带 ``tree`` 和 ``checked_at``。
它可能早于本次视图。缺少记录表示尚无可用依据。查询不会重新运行依赖或插件。

.. list-table::
   :header-rows: 1

   * - 依据
     - 排查方向
   * - ``time``、``dependency``
     - 核对流程日历、时间、上游状态、事件和进度值
   * - ``limit``、``local_capacity``
     - 分别检查工作流令牌和本地提交命令名额
   * - ``registered``、``spawned``
     - 已登记待派生，或已启动提交进程。两者都不能证明外部受理
   * - ``command_succeeded``、``init``
     - 前者等待回报。后者来自作业本身，按本次尝试核对作业号
   * - ``submission_unknown`` 或 ``node.submission_unknown`` 为真
     - 保留尝试和占用，核对外部队列、脚本和收据，避免重提
   * - ``not_started``、``failed``
     - 核实此次提交未能启动或已经失败，结合任务状态和尝试判断

断线与预算
----------

默认轮询间隔 250 ms，单次网络请求上限 15 秒。空闲租期和单批时限各 120 秒。
读者遇到传输中断会退避并重试同一只读操作。历史失效等可恢复情况默认允许
两次连续重建。等待结果使用更严格的中断规则。凭据失效应清空本地派生数据和
程序仍持有的旧视图引用。切换范围时关闭原读者。

服务最多同时容纳 4 个监控读者，同一身份最多 2 个。独立等待者也占一个名额。
每个读者的待处理变化最多 16,384 个键、16 MiB，服务合计最多 64 MiB。
一个字段、记录、批次分别最多 16、64、512 MiB。Python 客户端组装预算为
640 MiB，服务监控保留预算为 1,536 MiB。这些是内部记账上限，进程还需
解释器、传输及其他运行内存。超限、失权、旧服务和观察中断的处理见
:doc:`/operation/troubleshooting`。测量方法见 :doc:`/develop/monitor-performance`。

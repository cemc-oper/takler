TUI 使用
========

``takler-tui`` 是基于 `Textual <https://textual.textualize.io/>`_ 的
终端图形界面：左侧是节点树，右侧按 tab 查看选中节点的属性、参数、
脚本与作业输出，快捷键和右键菜单执行常用控制操作。

安装与启动
----------

TUI 依赖 ``tui`` extra （ ``textual`` 与 ``rich`` ）：

.. code-block:: bash

    pip install "takler[tui]"

启动：

.. code-block:: bash

    takler-tui                          # 等价于 python -m takler.tui
    takler-tui --host 10.0.0.8 --port 33083
    takler-tui --connect-file /path/to/connect.yaml
    takler-tui --scope /flow/task

地址与凭据
~~~~~~~~~~

地址按每个字段分别解析。显式 ``--host`` 与 ``--port`` 优先，其次为
``--connect-file`` 或 ``TAKLER_CONNECT_FILE`` 所指的配置文件，然后是
``TAKLER_HOST`` 和 ``TAKLER_PORT``，默认 ``localhost:33083``。

传输优先用配置的 ``server.transport``，其次是 ``TAKLER_TRANSPORT``，
默认 gRPC。选择 HTTP 时安装 ``takler[http]``，配置文件提供的端口取自
``server.http.port``。TUI 也读取 ``security.ca_file``、``security.server_name``
和 ``security.operator_secret_file``。相应的 ``TAKLER_TLS_CA_FILE``、
``TAKLER_TLS_SERVER_NAME`` 和 ``TAKLER_SECRET_FILE`` 环境变量优先。
启用鉴权时运行 TUI 的账户需要能读取运维凭据。详见 :doc:`/operation/connect-config`
和 :doc:`/operation/security`。

先看状态，再选节点
------------------

启动后默认持续读取 :doc:`monitoring` 的六组公开字段。工具栏下方显示监控状态、
当前版本和首读进度。``Monitor current v42.17`` 表示本次读者已确认树版本
42、观察序号 17。``receiving`` 期间可看到目标版本、页数和记录数。
``confirming`` 表示本地已安装且仍在等待确认。

* **范围和统计。** 顶部给出所选范围的总节点数和各状态的任务数，
  包含折叠的子树。挂起数单独统计，可能与其他计数重叠。告警包括中止任务和
  受理未知任务。按 ``!`` 逐一跳转。按 ``/`` 搜索路径，键入片段后按回车。
* **展开与切换。** 节点颜色见 :doc:`node-status`。按空格展开或折叠。
  大分支先创建 256 行，选末尾的 ``… more`` 加载下一批。展开和查看详情
  使用本地视图。按 ``s`` 只监控选中子树，按 ``b`` 返回上级。范围切换会清空
  旧视图并建立新读者。
* **暂停与刷新。** 默认约每 250 ms 检查一次，传输大批次时显示进度。
  关闭工具栏 ``auto`` 后，读者释放租约，保留带暂停时间和 ``stale`` 标记的视图。
  此时 ``r`` 只刷新一次。重新开启 ``auto`` 后重新取基线。暂停显示不暂停调度。
* **异常处理。** 断线后旧数据标记为陈旧，失权会撤下视图。看到
  ``Selection changed or stale`` 时，先核实范围、代次和尝试再操作。
  菜单和确认框会复核选中目标。通过复核的控制命令仍按路径发送，
  成功后触发刷新。操作回执和稍后看到的状态需要分别核对。

只有监控入口缺失且旧查询能力有效时，才会出现 ``Legacy service``。
此时只读摘要和选中节点的独立详情，界面标明采样时间。自动刷新按 60 秒倒计时，
增量与重建见 :doc:`query`。网络异常、资源不足、服务拒绝访问都应先排查原因。

五个 tab
--------

info
    选中节点的公开定义、运行状态、事件、进度、限制和依赖。先看服务和祖先
    的暂停状态，再看 ``Last check`` 的原因、树版本和检查时间。
    它只说明上次调度判定。没有记录时不能推断依赖已经满足。

parameters
    在完整视图中，``kind`` 标明 ``local`` 或继承来源路径及 ``user`` 或
    ``generated``。最近的绑定生效。``<null>``、空串、零和已脱敏的值
    分别显示。长文本可用 :doc:`query` 的限定范围快照另查。

script
    选中任务的 ``TAKLER_SCRIPT`` 模板文件。

job
    选中尝试的 ``TAKLER_JOB`` 引用。完整监控缺少本次引用时不猜测上一次的文件名。

output
    ``TAKLER_JOBOUT`` 指向的输出末尾 1000 行和相关文件清单。点选文件可另读内容。

.. note::

    三个文件页直接访问 TUI 所在主机的文件系统。先确认与服务共享目录且当前用户
    有权限。``Local files`` 给出单独的采样时间。读者陈旧时暂停读取，
    切换任务或尝试后不会安装上一对象的迟到内容。操作系统文件访问权限独立于
    监控凭据。详见 :doc:`job-management`。

快捷键与右键菜单
----------------

查询与导航：

.. list-table::
    :header-rows: 1
    :widths: 16 84

    * - 按键
      - 作用
    * - ``r``
      - 请求一次刷新，暂停时单次读取
    * - ``/``、回车、``Esc``
      - 按路径片段搜索、跳转或关闭搜索，忽略大小写
    * - ``F3``
      - 在命中项间循环，包含未展开节点
    * - ``!``
      - 跳转至下一个中止或受理未知的任务
    * - ``p``
      - ping 服务，状态栏显示往返耗时
    * - ``m`` 或右键节点
      - 打开选中节点的操作菜单
    * - ``空格``
      - 折叠 / 展开节点
    * - ``s``
      - 进入选中节点的子树
    * - ``b``
      - 返回上级范围
    * - ``q``
      - 退出

控制操作（需先选中节点，成功后自动刷新）：

.. list-table::
    :header-rows: 1
    :widths: 16 84

    * - 按键
      - 作用
    * - ``Ctrl+R``
      - Run ：立即运行任务（仅任务节点出现在菜单中）
    * - ``Ctrl+Q``
      - Requeue ：重置节点及子树回排队状态
    * - ``Ctrl+S``
      - Suspend ：挂起节点及子树
    * - ``Ctrl+U``
      - Resume ：解除挂起
    * - ``Ctrl+F``
      - Force complete ：直接把节点置为 ``complete`` （弹确认框）
    * - ``Ctrl+D``
      - Free dependencies ：解除全部依赖（等价
        ``free-dep --dep-type all`` ）

右键菜单（或 ``m`` ）与快捷键一一对应，另多一项 **Force…** 子菜单：
可把节点强制置为 ``complete`` / ``queued`` / ``submitted`` /
``active`` / ``aborted`` / ``unknown`` 之一，当前状态对应的项会被
禁用。所有 Force 操作都会先弹确认框，且只作用于选中节点本身
（不下沉到子孙）。这些操作的命令行等价形式见 :doc:`/guide/cli` 。

.. tip::

    在开启 XON/XOFF 流控的终端里， ``Ctrl+S`` / ``Ctrl+Q`` 可能被
    TTY 拦截而表现失灵；执行 ``stty -ixon`` 或换用默认关闭流控的
    终端即可。

公开视图和文件
--------------

查看树和参数无需安装服务执行插件。未知类型仍可展示公开字段，只有
``node_kind=task`` 的节点提供 Run。已脱敏或空值的参数不会被用来猜测
本地文件路径。文件可能包含凭据或业务数据，避免把其原文写入工单或截图。

事件驱动调度与服务升级
======================

现有工作流完成 ``begin`` 后，前置任务上报完成、事件置位、标尺更新或限额释放，
都会触发服务重新检查依赖。关闭 TUI 或退出客户端不影响调度。
服务默认每 10 秒仍做一次巡检。无需修改工作流格式或另外启动通知进程。

运行一条短链
------------

按 :doc:`deployment` 安装服务端。在源码仓库根目录运行以下示例。
它使用临时目录、回环地址和两个本地 Shell 作业，需要环境中的
``takler-client-py`` 能被作业脚本找到。

.. code-block:: bash

    uv run --no-sync python doc/examples/getting_started/event_wakeup.py

两个任务使用同一份模板。第二个任务等第一个任务的有效 Complete 上报。
示例中的短暂休眠用于观察结束条件，服务自行决定何时放行。

.. literalinclude:: /../examples/getting_started/event_wakeup.py
   :language: python
   :start-at:     flow = create_flow(home)
   :end-at:     flow.begin()
   :dedent: 4

正常结束时，每个任务输出路径、终态和尝试次数。

.. code-block:: text

    /demo/hello complete 1
    /demo/again complete 1

如果先启动空服务，使用 :doc:`/guide/cli` 的 ``load`` 注册定义，再用
``begin`` 启动。仅加载定义不会自动放行。已有检查点时先按下文核对恢复状态。

何时重新检查
------------

* **状态变化。** 服务在最外层写入结束后合并检查请求。连续上报不会推迟
  首条请求设定的检查时间。当前的合并区间约为 25 毫秒，实际等待还包括
  写锁竞争、分片轮转和同步钩子。它不构成响应时限。命令逐条处理，
  一次检查可以看到多条命令的结果。
* **内置时间。** 如果在示例中给后继添加 ``second.add_time("08:00")``，
  服务按 Flow 日历等待相应的分钟。前置先完成时要等到点。先观察到
  08:00 时，时间条件保持满足，待前置完成再检查。纯状态检查不会改变
  ``DATE``、``TIME`` 或时间条件。节点暂停时仍可观察时间，
  整个服务暂停时停止推进。错过未观察到的整分钟不会自动补跑。
  自定义日历更新和日历回调沿用周期路径。详见 :doc:`/guide/attributes/time`。
* **业务限额。** 当前任务及祖先所需的令牌都可用后才可能获准。
  令牌归还时服务重新检查竞争者，其他任务也可能先取得令牌。
  参见 :doc:`/guide/attributes/limit`。
* **提交命令。** 走内置自动提交路径的 Shell 任务，在本地命令名额不足时
  保持 ``queued``，不分配尝试、占用业务令牌或生成脚本。空位出现后按
  Flow 轮转复核。每个事件循环最多 128 条未结束命令（含预留），其中最多
  16 条运行。外部作业的排队和启动由执行系统决定。

调度器只给内置自动提交路径预留名额。显式 ``run``、直接调用
``ShellRunner.spawn`` 及自行提交的扩展仍可能遇到即时容量错误。
``submitted`` 可能还在等本地进程槽。收到有效 Init 后才进入 ``active``。
排查前先看 :doc:`/guide/job-management` 和 :doc:`troubleshooting`。
公开查询保留原字段，单看 ``queued`` 无法区分所有等待原因。

Python 嵌入和扩展
-----------------

``TaklerServer(scheduler_interval=...)`` 设置周期巡检的间隔，单位为秒。
内置分钟唤醒和变更通知独立工作。应在服务事件循环内串行修改原有 Python
对象，使用公开节点方法。工作线程把结果投递回该循环。直接改内部字典无法
保证通知、状态或检查点的一致性。

同步 ``@task``、自定义依赖解析和运行钩子仍在服务线程上执行。
回调可能被更多次检查，依赖判断应避免产生外部副作用。分片不会中断一个
正在运行的同步回调。耗时工作交给作业执行。扩展的提交边界与注册要求见
:doc:`/develop/extending`，扫描和异常处理见 :doc:`/develop/architecture`
和 :doc:`resilience`。

升级前检查配套环境
------------------

本版使用 ``takler-core-native==0.1.8``，同时提供 ``SERVICE_API=10``、
``SUMMARY_API=1`` 和实验性的 ``EMBEDDED_API=2``。先按 :doc:`packages` 校验包和加载路径。
在单独的虚拟环境中安装同批 ``takler[server]`` 与目标 Python、平台匹配的
原生包。保留旧环境及其扩展、作业模板、配置和启动参数。先在新环境验证，
此步骤只构造服务对象，不启动监听或保存检查点。

.. code-block:: bash

    python - <<'PY'
    from importlib.metadata import version
    import takler_core_native as native
    from takler.server import TaklerServer

    print(version("takler"), version("takler-core-native"), native.SERVICE_API,
          native.SUMMARY_API, native.EMBEDDED_API)
    print(native.takler_core_native.__file__)
    print(TaklerServer().scheduler.core_backend.state_owner)
    PY

确认输出包含 ``0.1.8 10 1 2`` 和 ``takler_core_native.LiveCore``，并核对实际动态库。
服务接口不全时拒绝构造。旧 Core 0.1.5 也支持服务 API 10，单看服务启动
无法发现这种错配。定义 v1、公开查询 v1、检查点 v3、客户端命令和 RPC 均沿用
原接口。先核对自定义类型和外部执行器所需文件，避免只验证内置节点。

使用 :doc:`../guide/embedded` 的 ``tk.Server`` 时，还要核对嵌入接口。
版本 2 增加保存阈值、恢复目录进度和管理凭据轮换。原生包 0.1.7 的嵌入
接口是版本 1，服务和摘要接口版本与本版相同。安装错配时请在新环境
重新安装同一构建的两个 wheel，保留旧环境和原恢复目录。

暂停、切换与回退
----------------

升级或回退前先按 :doc:`handoff` 确认交接条件。以下命令假定客户端已经按 :doc:`connect-config`
指向目标服务并具备运维权限。整个过程中只允许一个实例向同一外部系统派生作业。

#. 用 ``takler-client-py server-halt`` 暂停，再用
   ``takler-client-py server-status`` 确认 ``halted`` 及原因。
   暂停会阻止新派生。尚未启动的提交命令可能被跳过，已启动的作业仍可上报。
   等待本地命令回调结算，记录每项已派生、明确未启动和结果未知的尝试。
#. 用 ``takler-client-py show --scope /demo/hello --show-all`` 查看状态和
   未知原因。将示例路径换成实际任务路径。需要同一版本的详情时，用
   ``takler-client-py snapshot --scope /demo --stream`` 读取整个目标 Flow，
   确认流末尾有 ``complete``，再与私有记录比对定义代次、尝试、作业文件引用、
   外部受理及 Limit 占用。
   参见 :doc:`/guide/query`。结果未知时保留身份和占用，禁止盲目重提。
   受理后应答丢失的处理见 :doc:`troubleshooting`。
#. 按 :doc:`deployment` 优雅停机，检查退出状态和最终保存结果。以受限权限
   保存主文件、``.b`` 备份及对账记录。最终保存失败时先查明最后可信版本及
   未覆盖的外部动作，停止交接。成功保存后对隔离副本和原件做只读检查。
   不能移交时保持隔离。只有允许新版受保护核查或符合移交前提时才启动目标。
#. 选择目标版本的整套服务和绑定。回退时一并换回旧环境。保持作业回报地址、
   凭据配置和脚本可达。按 :doc:`checkpoint` 从已核实的文件恢复。
   API 10 使用 ``--expect-recovery``，并校验选定文件的摘要。
   先确认 ``halted``、实际来源、保存时刻和在途数，再与外部记录逐项复核。
   使用备份时尤其要找出备份之后已派生的作业。
#. 按 :doc:`reconciliation` 核对全部提交方、外部作业和占用。API 10 未核准时
   ``server-resume`` 返回 33，人工与恢复暂停都保留。修复保存故障也不会
   启动候选。API 9 无法识别新版处置记录，独立检查未通过时禁止交权。
   核对通过且完成相应版本的批准步骤后再显式恢复，核查实际派生与占用。
   回执丢失先查状态。

检查请求、扫描游标和未获准候选仅存在于内存中，恢复后由服务重新检查。
检查点只覆盖保存时的状态。回退不能通过清空目录、强制 Begin 或批量重排实现。
新旧读者切换、恢复后重建视图和主备验证范围见 :doc:`monitor-upgrade`。

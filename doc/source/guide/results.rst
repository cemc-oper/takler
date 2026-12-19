提交前预检与等待结果
====================

从仓库根目录启动本机示例。需要 Python 3.11 以上、POSIX Shell、服务端依赖
和配套的原生绑定。以下命令使用锁定的开发环境。

.. code-block:: bash

   uv run --locked --all-groups python -B doc/examples/getting_started/observe_result.py

脚本复用 :doc:`/tutorial/getting-started/first-workflow` 的 ``create_flow`` 和
``new_server``。它在私有临时目录准备模板，预检通过才把定义交给本机服务。
Shell 作业调用 ``takler-client-py`` 上报。预期输出中包括下列四行。

.. code-block:: text

   preflight passed
   observation success required_complete
   /demo/hello complete reported_complete
   Hello from Takler

最后一行来自独立读取的文件。脚本自己管理这个临时服务的生命周期。
如果已经有常驻服务，使用下文的只读脚本。

.. literalinclude:: /../examples/getting_started/observe_result.py
   :language: python

严格只读预检
------------

``preflight(source, template_roots=[...])`` 接受可信的内置 Flow、Bunch 或
v1 定义文档。文档可用模型、字典、JSON 字符串或字节传入。传字符串时传
JSON 内容。生产定义的路径和模板必须由调用方明确指定。

在已激活的客户端环境中执行第一行可检查教程模板，不需要服务和原生绑定。
第二行检查自己的定义。根目录可重复指定。运行前替换为本机可信路径。

.. code-block:: bash

   python doc/examples/monitoring/check_flow.py
   python doc/examples/monitoring/check_flow.py --definition flow.json --root ./templates

.. literalinclude:: /../examples/monitoring/check_flow.py
   :language: python

* 只有 ``report.ok`` 为真才全部通过。``failed`` 至少有一项确定错误。
  ``unverified`` 表示没有发现确定错误，但仍有无法验证的部分。
  示例分别以 0、1、3 退出，命令行用法错误为 2。
  同时检查 ``problems`` 和 ``unverified``，按 ``node``、``field``、``code``
  和可选行号定位。不要靠解析报错文字放行。
* ``definition_sha256`` 标识规范化定义，``input_sha256`` 还计入模板根和
  读取的输入。目录、内容或检验范围变化时重新检查。解析失败时摘要可能为空。
  失败报告的摘要只覆盖已检查的部分。
* 检查内置类型、结构、Trigger、Complete 与 Limit 引用，在内存预览 Shell
  脚本和提交命令。``jobs`` 只给节点、字节数与假设名称。日期、尝试、
  主机、口令等运行时字段可使用占位值。预检不分配真实尝试，不写作业、
  输出或检查点，不执行命令，也不向服务发送定义。
* 路径相对当前工作目录解释。模板和静态 include 只从授权目录内的普通
  UTF-8 文件读取，拒绝 ``..``、符号链接和越界路径。选取明确存在的
  最小根目录。模板支持直接取变量、常量、静态 include 及受限的
  ``default`` 过滤器。提交命令还支持 ``shquote``。缺少必需变量会报
  ``undefined``。动态 include、依赖外部定义的引用或无法检查的扩展要另行验证。
* 旧的 ``check_job_creation`` 会生成预览文件。两者都不能证明实际队列可用、
  下游程序正确或业务时限可达。预检不替代执行器自身的校验。

选择一次要等的工作
------------------

用 :doc:`monitoring` 的脚本读取已存在的服务。示例中 ``/test/t1`` 是
:doc:`/tutorial/getting-started/starting-the-flow` 中的任务。运行第二行前
先把路径换成实际流程的出口与必需分支。

.. code-block:: bash

   python doc/examples/monitoring/observe.py --scope /test --exit /test/t1 --timeout 10 --again 30
   python doc/examples/monitoring/observe.py --scope /forecast --exit /forecast/merge \
       --required /forecast/left --required /forecast/right --timeout 60

``--scope`` 指定一个 Flow 或其子树。``--exit`` 可以有多个。
把决定成败的上游任务列在 ``--required`` 中。例如右支失败后，汇合任务可能
一直排队。只等汇合任务无法判断右支已经失败。所有路径必须在范围内且不重复。
当前支持内置 Task 和 Shell 任务。

脚本先用最多 30 秒等待读者检查，确认服务、定义代次和已知尝试，
随后关闭探测会话。等待阶段另开专用读者。``timeout`` 是这次观察的秒数，
从调用开始计入连接、解码和判定时间。使用单调时钟，到达截止时刻即超时。
退出读者和调用方回调可能另需时间。

.. literalinclude:: /../examples/monitoring/observe.py
   :language: python
   :start-at: def observe(
   :end-before: def wait_for_target(

``result.last`` 是最后一次可信采样，可能为空。``started_at``、``deadline``、
``finished_at`` 和采样的 ``sampled_at`` 使用本机单调秒。
``last.as_of``、任务起止时刻与上次调度检查来自服务。两种时钟不能直接相减。
调用方可传入短小的 ``on_progress(sample)``，在调用线程接收新的非终态版本。

.. list-table:: 示例的返回值与处理方式
   :header-rows: 1
   :widths: 31 10 59

   * - ``result.status``
     - 退出码
     - 含义与下一步
   * - ``success``
     - 0
     - 必需任务及出口均有同一版本、匹配尝试的完成依据。再核对产物和外部退出状态
   * - ``failed``
     - 1
     - 必需任务或出口有确定失败证据。按 ``last.tasks`` 查尝试、失败原因和上次检查
   * - ``timeout``
     - 3
     - 观察到期。所等任务可能继续运行。保留目标和采样，按需明确再次观察
   * - ``denied``、``disconnected``、``stopped``
     - 4
     - 失权、断线或收到停服信号。失权会清除最后采样。重新核实服务和权限
   * - ``definition_changed``、``session_changed``、``attempt_changed``
     - 4
     - 身份已变。先核实是否要选择新目标，不能把后继的结果归给原任务
   * - ``unavailable``
     - 4
     - 读者无法提供可信依据。检查范围、服务能力和预算，不用摘要推断成功

没有明确完成依据的 ``complete``、仍在等待的时间条件、暂停和未知受理都
可能使采样继续显示 ``waiting``。只有看到实际重排或重试证据才报告
``retrying``。一次调用中首次观察到的尝试会被固定。它不会自动追随下一次尝试。
需要恢复或重建时，本次等待退出，由调用方选择下一步。

**等待不会停止服务、取消作业、重排任务或释放业务令牌。** 原有的
``serve(until_complete=True)`` 和 ``run_server_until_complete`` 仍按整棵树
完成来管理服务，分支失败可能继续等待。以下脚本仅在显式给出 ``--again``
且第一次超时有可信采样时，再绑定原服务实例、原代次和最后见到的尝试等一次。
单独重启脚本会从当前服务重新选择目标。``replace`` 来自标准库 ``dataclasses``。

.. literalinclude:: /../examples/monitoring/observe.py
   :language: python
   :start-at: def wait_for_target(
   :end-before: def seconds(

常见排查步骤见 :doc:`/operation/troubleshooting`，切换服务前先阅读
:doc:`/operation/monitor-upgrade`。

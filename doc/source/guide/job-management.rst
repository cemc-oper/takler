作业管理
========

本页说明依赖满足后如何取得提交名额、生成文件、启动命令以及处理失败和
未知结果。只读检查模板和等待指定任务的结果见 :doc:`results`。
对照当前限制和上次调度原因见 :doc:`monitoring`。脚本写法见 :doc:`/guide/task-script`，调度时机与暂停切换见
:doc:`/operation/scheduling`。

作业创建全过程
--------------

调度器判定任务可以运行后调用
:py:meth:`Task.run <takler.core.Task.run>` ，对
:py:class:`~takler.tasks.shell.ShellScriptTask` 来说一次运行尝试的
完整路径如下：

服务状态为 ``halted`` 时，自动调度和手动 ``run``（包括 ``--force``）
均不会进入执行：不增加 ``try_no``、不分配 ``attempt_id``，也不准备
本轮作业文件。节点 ``resume`` 不改变服务状态；已有作业可继续运行并
上报 child 结果。先用 ``server-status`` 核实原因，恢复保护期间须通过
:doc:`/operation/reconciliation` 的核准与复查，之后使用
``server-resume`` 继续调度；若仍有 checkpoint 故障，需先修复保存。

.. mermaid::

    flowchart TD
        ready["条件满足的内置自动 Shell"] --> slot{"有未结束命令名额？"}
        slot -->|没有| wait["保持 queued，等待后复核"]
        wait --> ready
        slot -->|有| run["预留名额并调用 Task.run()"]
        run --> before["准备身份并执行 before_run"]
        before --> check{"授权前复核"}
        check -->|仍符合条件| create["授权，渲染脚本和命令"]
        check -->|资格已变| release["撤销临时准备并归还预留"]
        create --> enqueue["ShellRunner.spawn 登记异步命令"]
        enqueue --> submitted["after_run 进入 submitted"]
        submitted --> process["等待进程槽并核对身份"]
        process --> start["启动本地提交命令"]
        start --> active["有效 Init 确认作业已运行"]

#. 内置自动提交先取得本地命令名额，再进入 ``Task.run()``。
   准备本轮身份时增加 ``try_no``，分配 ``attempt_id`` 和作业口令，
   清除旧 ``task_id`` 与 ``aborted_reason``。执行 ``before_run``
   后再核对当前资格。授权成功仍可能在渲染或派生时失败。
#. ``create_job_script`` 刷新生成参数，根据 ``TAKLER_SCRIPT`` 渲染脚本，
   写入文件并增加属主执行位。``render_job_command`` 渲染
   ``TAKLER_SHELL_JOB_CMD``。
#. ``ShellRunner.spawn`` 登记异步命令。``after_run`` 将任务置为
   ``submitted``。本地命令等待进程槽，启动前再次检查身份与服务状态，
   然后才通过 ``/bin/sh -c`` 派生。此时外部作业可能仍在排队。
#. 有效的 ``init`` 上报使任务进入 ``active``，随后由 ``complete`` 或
   ``abort`` 收尾。同步渲染失败或无法登记异步命令时，当前尝试可能直接
   ``aborted``。等待进程槽或实际启动命令时失败，则可能已经进入
   ``submitted``。

生成变量与文件
--------------

一次尝试涉及三个 generated 变量（``ShellScriptTask`` 额外生成，
完整变量表见 :doc:`/guide/variables` ）：

.. list-table::
    :header-rows: 1
    :widths: 22 40 38

    * - 变量
      - 取值
      - 说明
    * - ``TAKLER_SCRIPT``
      - ``script_path`` ，可用同名 user 参数覆盖
      - 任务脚本路径
    * - ``TAKLER_JOB``
      - ``{TAKLER_HOME}{节点路径}.job{attempt_id}``
      - 渲染产出的作业文件，每次尝试一个新文件
    * - ``TAKLER_JOBOUT``
      - ``{TAKLER_HOME}{节点路径}.{attempt_id}``
      - 默认提交命令下 stdout 与 stderr 的共同落点

两个路径都会解析为绝对路径。以 ``TAKLER_HOME=$HOME/takler-tutorial``
、任务 ``/test/t1`` 、两次执行的 UUID 分别为 ``<uuid-a>`` 与
``<uuid-b>`` 为例，目录里会出现：

.. code-block::

    $TAKLER_HOME/test/t1.takler   # 用户编写的脚本
    $TAKLER_HOME/test/t1.job<uuid-a>  # 第 1 次尝试的作业文件
    $TAKLER_HOME/test/t1.<uuid-a>     # 第 1 次尝试的输出
    $TAKLER_HOME/test/t1.job<uuid-b>  # 第 2 次尝试的作业文件
    $TAKLER_HOME/test/t1.<uuid-b>     # 第 2 次尝试的输出

旧尝试的作业文件与输出**不会**被清理，按 ``attempt_id`` 并存，便于
回溯上一次失败。

try_no 与作业口令
-----------------

``try_no`` 标记这是第几次尝试：每次运行前加一， ``requeue`` 时清零
（``requeue`` 意味着下一轮从第 1 次重新计起，但文件路径不复用）。
每次加一的同时轮换一次性作业口令
``TAKLER_PASS`` ——43 个字符的 URL-safe 随机串，不含 shell 元字符，
可直接写进作业脚本。
``attempt_id`` 是每次实际执行新生成的 UUID；即使 ``requeue`` 后
``try_no`` 再次为 1，身份也不会复用。``TAKLER_RID`` 仍是 init 上报的
作业标识，不能代替 ``attempt_id``。
实际执行的 job/jobout 默认文件名包含完整 ``attempt_id``，所以再次
执行且 ``try_no`` 相同也不会覆盖上轮文件。若显式覆盖路径，须恰好
包含一次 ``{attempt_id}`` 占位符；写入前会检查路径冲突。

口令是 child 命令的凭据：启用鉴权后，服务只接受携带当前口令的
上报，过期口令（如 requeue 之前启动的旧作业）会被识别为僵尸。
口令不入 ``show`` 输出，也不入 checkpoint 的定义或运行态（checkpoint 的
``secrets.job_passwords`` 映射单独保存）。完整叙述见
:doc:`/tutorial/advanced-topics/zombies` 。

定制作业提交命令
----------------

提交命令取自变量 ``TAKLER_SHELL_JOB_CMD`` ，未定义时用默认值：

.. code-block::

    {{TAKLER_JOB}} 1> {{TAKLER_JOBOUT}} 2>&1

即直接执行作业文件， stdout 与 stderr 一并重定向到
``TAKLER_JOBOUT`` 。模板本身也用 Jinja2 渲染，上下文与脚本渲染
相同（全部可见变量），因此可以在 flow 或容器上定义一次供整棵
子树共享：

.. code-block:: python

    # 单独留存 stderr，并记录每次提交时间
    flow.add_parameter(
        "TAKLER_SHELL_JOB_CMD",
        "date >> {{TAKLER_JOBOUT}}.log; "
        "{{TAKLER_JOB}} 1>> {{TAKLER_JOBOUT}} 2> {{TAKLER_JOBOUT}}.err",
    )

脚本文件在每次尝试时重新读取并检查大小，即使路径和修改时间没有变化。
对只含文字和直接变量替换、源码至多 4,096 个字符的模板，服务可复用
Jinja2 编译结果。进程最多缓存 64 个条目，按源码区分脚本与提交命令。
每次渲染仍使用当前尝试的变量。包含文件、过滤器、调用和控制语句走完整渲染路径。
模板源码可能留在进程内存中，请避免将凭据直接写在源码里。

路径等需要作为**单个 shell 参数**插入命令的值应使用 ``shquote``
过滤器，例如 ``orvix submit --scheduler local {{ TAKLER_JOB | shquote }}`` 。
它按 POSIX shell 规则引用空格、引号和特殊字符，不应再手工添加一层双引号。

查找沿父链进行（
:py:meth:`Node.find_parent_parameter <takler.core.node.Node.find_parent_parameter>`
），离任务近的定义优先。

.. note::

    提交命令退出成功只说明本地命令成功执行，作业仍需回报。
    自定义命令应保留真实退出码。总是返回 0 的包装器会掩盖提交错误。

如果站点命令另写一个附属文件，可在 Flow 或 Task 上声明
``TAKLER_JOB_INFO_SUFFIX``。例如 ``.receipt.json`` 表示将该后缀附加到当前
``TAKLER_JOB`` 的路径。后缀以点和英文字母或数字开头，后续字符可用英文字母、
数字、点、下划线及连字符。预检和运行都会检查路径冲突。查询协议沿用字段
``orvix_info_path``。未声明时该字段为空。服务不从命令名称推断文件位置，
也不读取此文件判断作业是否受理。

作业失败如何变成 aborted
------------------------

失败回调先核对本轮 ``attempt_id``、定义代次和当前树中的对象归属。
有效的 child ``complete`` 或 ``abort`` 一旦生效，后续命令退出不会覆盖终态。

* ``head.takler`` 的 trap 可在脚本出错时执行 child ``abort``，
  服务立即将当前尝试置为 ``aborted``。
* 渲染失败、等待命令槽超时或确定未能启动本地 shell 时，当前尝试可置为
  ``aborted`` 并释放业务限额。
* 未配置 ``TAKLER_SHELL_JOB_CMD`` 时，服务直接运行本地脚本。脚本异常
  退出且尚未回报终态时，服务以进程错误将本轮尝试置为 ``aborted``。
* 只要显式配置了 ``TAKLER_SHELL_JOB_CMD``，即使模板调用本地脚本，
  也按可能将作业交给其他进程的提交命令处理。命令非零退出、超时或被取消，
  若外部受理情况不明，服务保留 ``submitted``、本次身份及 Limit 占用，
  记录 ``submission_unknown_reason``，禁止自动重投。有效的 ``init``
  能确认作业已运行，之后提交命令报错也不会中止活动作业。

核实流程见 :doc:`/operation/troubleshooting`。

提交命令的有界执行
------------------

同一事件循环中的所有 ``ShellRunner`` 共享 128 个未结束名额，包含预留、
已登记且等待进程槽的命令、执行中的命令和仍在回调的命令。其中最多
16 条同时运行。等待进程槽和执行命令各限 60 秒。默认本地脚本也受命令
运行时限约束。外部调度系统受理后，作业可继续排队或运行。

* **尚未取得名额。** 内置自动 Shell 保持 ``queued``，不消耗尝试、不占用
  业务限额、不运行钩子或渲染脚本。这个阶段还没有进入 60 秒排队计时。
  名额归还时在各 Flow 间轮转，重新检查祖先、触发、时间、身份与限额。
  显式 Run 和直接调用执行器仍做即时容量检查。
* **已登记但未派生。** 等待进程槽前和实际启动前均复核当前尝试、代次、
  对象归属和服务状态。自动提交也检查节点及祖先暂停标记。暂停服务或
  关机时跳过尚未启动的命令。能确认未启动的当前提交可转为 ``aborted``，
  失效回调不能覆盖新尝试。
* **已派生。** 回收本地进程组无法证明外部作业已终止。``sbatch``、
  ``orvix submit``、带环境赋值的命令与站点包装器都按上面的规则处理。
  本地命令名额归还时，作业可能仍占用业务限额。

模板输入与渲染脚本各限1MiB，提交命令限64KiB。提交包装命令stdout/stderr
不在服务内存中缓冲；需在脚本或orvix指令中配置作业输出，不要依赖提交
命令stdout作为可靠的作业ID来源。这些上限不构成吞吐或生产容量承诺。

权限位与 umask
--------------

新建作业文件通过普通 ``open(..., "w", encoding="utf-8")`` 直接写入最终路径，
创建请求权限为 ``0666``，由内核处理目录默认 ACL 和进程 umask。
takler 不读取、计算或复制 ACL，只在写入后增加 **属主执行位**
（``mode | 0o100``）。没有默认 ACL 时，``umask 077`` 得到 ``0700``，
``umask 022`` 得到 ``0744``；有默认 ACL 时以实际继承结果为准。

覆盖已有普通文件时直接截断并写入原文件，通常保留原权限和 access ACL，
不会重新继承目录默认 ACL。takler 仍只增加属主执行位。

为减少 HPC 共享文件系统上的元数据操作，生成路径不使用暂存文件、原子替换、
逐级目录安全检查或 ACL/xattr 查询与复制。父目录按需创建，路径和链接遵循
操作系统原生语义；作业目录及路径配置应由受信任的运维人员管理。

写入失败可能留下空文件或不完整内容，不保证旧内容保留。生成失败沿用
``JobSubmissionError`` 处理，不提交作业。脚本包含 ``TAKLER_PASS``，
可读范围由部署权限决定，见 :doc:`/operation/security`。

现状限制
--------

* 默认提交命令直接执行本地 job。HPC 部署通过 ``TAKLER_SHELL_JOB_CMD``
  调用站点选定的提交程序。服务节点运行提交命令，计算
  作业可在集群队列中运行，见 :doc:`/tutorial/hpc-appendix`。
* **没有 kill 实现**：takler CLI/TUI 未接入作业终止。按实际执行方式使用
  orvix、调度系统或本地进程工具终止作业，再核对 takler 状态。
* **作业输出不经过 RPC** ：输出文件留在 ``TAKLER_HOME`` 下，
  客户端命令取不到内容； TUI 的 output 页是直接读本地文件，
  因此要求 TUI 与服务能访问同一文件系统

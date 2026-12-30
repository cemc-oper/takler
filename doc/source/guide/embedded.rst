在一个 Python 脚本里运行 Flow
================================

安装同版 ``takler[server]`` 后，可以试用 ``takler.Flow`` 和 ``takler.Server``。
这个入口在同一个进程启动 Rust 调度线程。只用 Python 任务和内置任务时无需监听端口。
脚本可以等待指定的一次运行完成，或者保留服务，继续接收其他 Flow。
当前实验范围是 Linux 本机的可信程序。跨主机作业、分级权限、gRPC 客户端与 TUI
仍使用 :doc:`/operation/scheduling` 中的服务。

最短示例
--------

.. code-block:: python

   import takler as tk

   @tk.task
   def prepare(ctx, cycle):
       ctx.log(f"准备 {cycle} 时次")
       return {"cycle": cycle}

   flow = tk.Flow("daily")
   first = flow.task("prepare", prepare, cycle="00")
   flow.noop("finish", after=first)
   result = tk.run(flow)
   result.raise_for_status()
   print(result.outputs["/daily/prepare"])

``tk.run`` 在终态关闭自己创建的服务。已有事件循环时使用
``result = await tk.run_async(flow)``。回调抛出异常时任务失败，
``result.raise_for_status()`` 会抛出带结果的 ``tk.RunError``。
``timeout`` 限制等待时间。捕获 ``tk.WaitTimeout`` 后用 ``exc.run``
取回运行，继续 ``wait()`` 或请求 ``cancel()``，待执行器退出后再关闭
``exc.run.client``。取消 ``run_async`` 的等待只影响等待者。
如果取消发生在启动或等待运行期间，直接捕获 ``asyncio.CancelledError``，
可从 ``exc.run`` 取回原运行。启动已经交给线程时，取消会等到取得原句柄，
即使多次取消也不会重复提交。需要停止业务任务时请显式调用 ``exc.run.cancel()``，
继续核对结果和未决尝试，再关闭服务。

注册函数、类和 Shell
---------------------

下面的示例依次检查输入、执行协程、运行本机脚本。
在源码仓库根目录执行两次，第二次先启动空服务，再从回环客户端装载同一份定义。

.. code-block:: bash

   uv run --locked --all-groups python doc/examples/embedded/workflow.py
   uv run --locked --all-groups python doc/examples/embedded/workflow.py --empty

.. literalinclude:: ../../examples/embedded/workflow.py
   :language: python

* 函数接收 ``ctx`` 和命名参数。同步和协程任务均在有界执行器中运行。
  每次调用都会重新构造 ``Task`` 实例。协程在执行器自己的事件循环中完成。
  避免从调用方传入绑定到另一个事件循环的对象。
* ``ctx`` 提供路径、定义代次、尝试身份、尝试号、Event、Meter、日志和协作取消。
  阻塞操作应设置自己的超时，在安全位置调用 ``ctx.raise_if_cancelled()``。
  等待取消请求被执行器确认之后才释放业务资源。Python 线程不隔离不可信代码。
* 注册身份由 ``type_id`` 和正整数 ``version`` 组成。修改实现时增加版本号。
  本地临时函数可省略身份。跨连接使用稳定身份，在服务端调用 ``register``，
  客户端也可直接引用 ``tk.TaskRef("weather.forecast", 1)``。
  网络端传递定义和有限 JSON 值，不传递可执行 Python 对象、脚本内容或命令。
  每次调用的输入和返回值分别限 64 KiB，每轮汇总返回值限 4 MiB。
  字典的键必须是字符串，元组会转为列表。整数范围为 ``-2**63`` 到
  ``2**64 - 1``，浮点数必须有限。嵌套深度最多为 100 层。
  对超出范围的编号可显式使用字符串。请用文件位置传递大型计算产物。
* 在本机构图时传入函数或类，会立即检查调用参数。使用 ``TaskRef`` 时，
  服务先核对注册的类型和版本。工作线程在调用前用宿主签名校验参数名和必填项。
  校验失败只结算一次，不进入业务代码或重试。类型注解本身不校验输入值。
  每次许可重新解码输入。类任务在每次尝试中创建新实例。
* 省略 ``type_id`` 时，直接随 Flow 装载的临时函数和 Shell 模板由使用它们的
  当前定义持有。使用本地 ``server.load(..., replace=...)`` 成功替换最后一份
  定义，或者装载失败后，服务会释放不再使用的临时注册。先前保留的只读
  快照仍可继续读取。若由回环客户端执行替换，宿主可在替换后调用
  ``server.prune_tasks()``，返回本次移除的临时实现数。调用方仍持有的 Flow
  也可能引用函数。显式调用 ``server.register(...)`` 安装的实现和带
  ``type_id`` 的版本一直保留到服务关闭，请在大量任务间复用这些实现。
* ``job_cmd`` 为站点配置的提交命令。在每个独立尝试目录中用 ``/bin/sh -c``
  执行一次，脚本位置由 ``"$TAKLER_JOB"`` 提供。按需在 ``environment`` 中
  设置站点变量。提交器可以换成站点包装命令。名称、退出码和第三方文件格式
  都不能代替作业自身的上报。只有能连回本机回环地址的作业适用此实验入口。
* ``with tk.child()`` 使用当前尝试的凭据。进入时上报开始，正常退出上报完成，
  异常退出上报中止。纯 Shell 脚本也可用
  ``"$TAKLER_PYTHON" -m takler.embedded.report init`` 和对应的
  ``event``、``meter``、``complete``、``abort`` 子命令。
  若单次结果在服务端编码后超限或本轮汇总结果超限，
  ``job.complete(value)`` 收到服务的明确拒绝后
  抛出 ``tk.ResultRejected``。可在 ``with`` 块内捕获，改报较小的结果或
  结果文件位置。异常离开块时会报告中止。终态回执丢失时，服务可能已经
  接收结果，退出块不会再发另一条终态。此时请先核对服务状态与独立记录。
  避免记录环境、打开 Shell 调试输出或将管理令牌传入任务。
  同一进程代多份作业上报时，分别调用 ``tk.child(environment=job_env)``，
  传入原命令交付的受保护环境映射。缺少字段时不会从进程环境补入。
  核对原服务地址和身份后，已上报开始的作业直接使用 ``job.complete()``
  等方法，避免进入上下文再次报告开始。提交器须保护每份作业的凭据。
  ``status()["terminal_reports"]`` 显示最近 4,096 份终态的诊断范围。
  同一尝试的原凭据再次报告相同内容计入 ``duplicates``，不同内容计入
  ``conflicts``。两种报告都会被拒绝，任务无法由错误信息推断之前的结果。
  超出范围的迟报同样被拒绝。重放恢复可核对的终态，拒绝计数从本次启动算起。
* 缺省使用临时作业目录，服务正常关闭时清理。要留下脚本和日志，
  请在 ``tk.Server(job_root=...)`` 中指定已有的私有目录。
  已派生后退出非零或超时会保留业务占用。若尚无子任务回报，等待返回
  ``uncertain`` 和 ``pending_run``。先核对外部记录，禁止据此自动重投。

在计算进程里执行纯 Python 工作
--------------------------------

一个耗时的协程仍占用一个工作线程。多个线程可以重叠等待，
纯 Python 计算在启用 GIL 的解释器中还会争用执行时间。
可以让应用创建一个有界的进程池，每次只送一小块纯计算。
同一个脚本仍然拥有服务，计算进程只接收可序列化的函数和计算参数。

.. code-block:: bash

   uv run --locked --all-groups python doc/examples/embedded/process_flow.py
   uv run --locked --all-groups python doc/examples/embedded/process_flow.py --empty

两种方式都计算从 0 到 1,999,999 的平方和，打印 ``2666664666667000000``。
第二种先注册实现，再用 ``TaskRef`` 从回环客户端装载。使用 ``spawn`` 并在
``if __name__ == "__main__":`` 内创建进程池和服务，避免子进程重复启动它们。

.. literalinclude:: ../../examples/embedded/process_flow.py
   :language: python

* 例子中四项任务共用本 Flow 的两个 CPU 名额和应用的两个计算进程。
  每项最多等一个分块。三个宿主工作线程可以给其他任务留下一个位置。
  多个 Flow 共享同一进程池时，还要单独限制总的在途请求。
* 取消由父进程中的回调检查，已经开始的分块结束后才能归还任务名额。
  进度、凭据和 ``TaskContext`` 都留在父进程。只把可以安全重算的工作
  交给计算进程。异常由等待结果的回调上报，进程意外退出后需要检查池的状态。
* 进程池与宿主共用系统用户的权限。对于需要独立提交和上报的站点作业，
  使用 ``Shell`` 的 ``job_cmd`` 配置一条命令。

独立启动空服务
--------------

.. code-block:: bash

   uv run --locked --all-groups takler-server --empty

终端显示实际回环地址及临时凭据文件的位置。用相同系统用户读取。
命令行启动的空服务支持内置任务。要预装自定义实现，请用 Python 的
``server.register(...)`` 和 ``server.serve()``。

.. code-block:: python

   import takler as tk

   with tk.connect(address, token_file=credential_file) as client:
       info = client.capabilities(tk.TaskRef("site.forecast", 2))
       print(info["slots"], info["limits"], info["tasks"]["site.forecast@2"])
       flow = tk.Flow("health")
       flow.noop("ready")
       handle = client.load(flow)
       run = client.begin(handle)
       run.wait(timeout=10).raise_for_status()

``server.capabilities(...)`` 和 ``client.capabilities(...)`` 都可在装载前查询。
``slots`` 给出 Python 与 Shell 的配置名额，当前空闲数见 ``status()``。
``limits`` 列出单次数据与每轮汇总结果的字节上限、每页行数及查询数量上限。
每次可查询至多 256 个 ``TaskRef``。已注册的稳定版本返回 ``"python"`` 或
``"shell"``，未安装、版本不符和临时实现均返回 ``None``。省略引用时
``tasks`` 为空字典。查询不安装实现，也不预留名额。装载时会重新核对。

``load`` 不会自动开始，``begin`` 返回本轮句柄。关闭客户端连接不会停止服务。
在上面的 ``workflow.py --empty`` 示例中，第一个连接保存
``running = client.begin(handle).handle`` 后关闭。第二个连接用
``client.attach(running).wait()`` 取回这一轮的结果，即使任务已在断开期间完成。
重连时再次调用 ``begin`` 会请求开始新一轮。
在空服务终端按 Ctrl+C 停止继续派发，等待已接手的任务结束后退出。

凭据与范围
~~~~~~~~~~

* 本机 ``Server`` 管理生命周期、实现注册、保存、恢复和授权。已开启监听时，
  调用 ``server.rotate_token()`` 更换管理令牌并撤销此前所有读者。服务地址
  保持不变，``serve()`` 的临时令牌文件同步更新。不要将返回值写入日志。
* ``connect`` 建立的管理连接可以读写全部 Flow。交叉依赖可以跨 Flow，
  有运行句柄的修改仍要求目标路径位于该句柄所属的 Flow 内。
  向其他读者仅交付指定范围的只读凭据。撤销前已批准的读取可以完成，
  未收完的管理请求在执行前会重新校验。旧客户端应重新取得新凭据。
* 一个作业仅能用自己的密码上报该尝试。管理令牌轮换不影响在途作业。
  这些权限约束的是服务入口。本机 Python 实现、命令脚本和系统用户都需可信。
  任务代码可以读取同一系统用户有权访问的文件，请避免打印环境或凭据。
  回环监听不提供跨主机的连接保护，不要将端口转发到外部网络。

成组装载与启动相互引用的 Flow
------------------------------

假设 ``/products`` 要等 ``/cycle/ready`` 完成，而 ``/cycle/finish`` 又要等两个产品
生成。任务可以依次执行，但逐个装载 Flow 时总有一条引用找不到目标。
用 ``load_many`` 把整组新定义交给服务，再用 ``begin_many`` 启动。
以下示例用一个共享名额限制同时处理的产品数。直接运行时无需监听端口。
加 ``--empty`` 时，先启动空服务并注册 Python 任务，再从回环客户端装入同一组定义。

.. code-block:: bash

   uv run --locked --all-groups python doc/examples/embedded/flow_batch.py
   uv run --locked --all-groups python doc/examples/embedded/flow_batch.py --empty

.. literalinclude:: ../../examples/embedded/flow_batch.py
   :language: python

* 两个操作各自校验整组并发布一次，返回值为按输入顺序排列的元组。
  ``load_many`` 只接受新定义。名称冲突、实现缺失或依赖引用出错时，
  本次新增的 Flow 一个也不会装入。已安装的稳定实现仍保留在服务中。
  装载成功后可以先检查状态，或单独启动部分 Flow。
* ``begin_many`` 接收当前定义或运行句柄。所有选中项共用 ``delay`` 秒的延迟。
  任一句柄过期、重复或仍有未结束的尝试时，整组启动都会被拒绝，已装入的定义仍在。
  重启已开始的 Flow 时传当前的 ``run.handle`` 并设置 ``force=True``。
  手动暂停继续生效。传入顺序不改变任务依赖、资源限制或轮转顺序。
* 启动后各个 ``Run`` 独立。一个 Flow 失败时，等待它成功的其他 Flow 可能一直排队。
  为等待设置超时，逐个核对结果，再决定是否取消相关运行。取消不会撤销已执行的作业。
  连接中断时先用 ``status()`` 核对当前句柄，通过 ``attach`` 继续观察，避免重复提交。
* 每批 1 至 1,024 个 Flow，单条管理请求编码后最多 32 MiB。
  ``api.capabilities()["limits"]["flows_per_batch"]`` 可查询批量上限。
  缺少这个字段时，请确认 Python 包与原生库都来自支持成组操作的同一次构建。

在第一次调度前暂停
------------------

在 Flow、容器或任务上调用 ``initially_suspended()``，暂停标记随定义一起装入。
下面的脚本先启动两个流程。输入检查可以立即运行，发布任务在显式恢复前不会
占用执行槽或业务名额。单脚本和先启动空服务两种方式都可运行。

.. code-block:: bash

   uv run --locked --all-groups python doc/examples/embedded/paused.py
   uv run --locked --all-groups python doc/examples/embedded/paused.py --empty

.. literalinclude:: ../../examples/embedded/paused.py
   :language: python

* 在构图时传 ``initially_suspended(False)`` 可撤销设置。装载后用
  ``api.resume(node)`` 恢复。启动后再补发 ``suspend`` 可能已错过首次派发。
  任务领取许可后，暂停不能撤回已发出的许可。检查
  ``api.capabilities().get("features", {}).get("initially_suspended")``
  可确认服务支持这项声明。
* ``inspect`` 和快照中的 ``suspended`` 对应节点自身。恢复子节点不会解除父节点
  的暂停。恢复时仍需满足延迟、依赖和限额。单个任务暂停时，整个 Flow 仍可运行。
* 只有装入新定义时才读取初始选择。同一代次强制重启保留手动选择。按路径操作
  时，传入旧的构图对象也会指向这个路径当前的节点。用 ``expected=run.handle``
  将暂停或恢复请求限定在指定运行上。

在运行中更新声明的参数
----------------------

用 ``parameter`` 在构图时声明参数。用 ``set_parameter`` 在声明处更新，
同时传入当前定义句柄或运行句柄。若已替换定义或已经开始下一轮，服务拒绝旧句柄。
下面的任务在参数达到阈值、事件置位并且进度达到 2 后才运行。

.. code-block:: python

   import takler as tk

   flow = tk.Flow("input").parameter("batch", 0).event("ready").meter("step")
   item = flow.noop("publish").when(
       "/input:batch >= 1 and /input:ready == set and /input:step >= 2"
   )
   with tk.Server() as api:
       run = api.begin(api.load(flow))
       api.set_parameter(flow, "batch", 1, expected=run.handle)
       assert api.get_parameter(item, "batch", expected=run.handle) == 1
       api.event(flow, "ready", expected=run.handle)
       api.meter(flow, "step", 2, expected=run.handle)
       run.wait(5).raise_for_status()

* 只读取用户声明的参数。默认向上查找最近的声明，传 ``inherit=False`` 只查当前节点。
  条件表达式写明声明节点的路径。同名事件和进度计优先于参数参与表达式求值。
  写入不会修改祖先的同名声明，也不会改动已绑定的 Python 任务参数。
* 布尔、整数、有限浮点数、字符串和 ``None`` 分别属于不同类型。整数范围为
  ``-2**63`` 至 ``2**64 - 1``。修改时沿用声明的类型，包括只表示空值的 ``None``。
  同一运行的并发更新按服务处理顺序生效。重复写入同值不会产生新的树版本。
* ``suspend``、``resume``、``event`` 和 ``meter`` 都接受可选的 ``expected``。
  ``api.capabilities()["features"]`` 的 ``parameters`` 和 ``guarded_edits``
  分别表示支持参数读写和限定运行的操作。任务上报仍使用自己的尝试凭据。

手动运行和重排任务
------------------

以下示例在输入事件尚未置位时手动运行一次检查，然后重排这组任务，
只解除检查任务的触发条件。两次执行有独立的尝试身份。

.. code-block:: bash

   uv run --locked --all-groups python doc/examples/embedded/manual.py
   uv run --locked --all-groups python doc/examples/embedded/manual.py --empty

.. literalinclude:: ../../examples/embedded/manual.py
   :language: python

每个操作只针对一个目标，传入 ``expected=job.handle``。成功时返回提交当时
的路径、状态、尝试号、尝试次数和版本。后续调度可能已使状态变化。
目标不属于这次运行、运行已取消、尚在恢复或子树有未决尝试时会拒绝操作。
若连接中断，先查 ``inspect`` 和 ``job.result()``。不要直接重发可能已生效的命令。

* ``run_task`` 只允许排队中的单个任务跳过自身与祖先的时间及普通触发条件。
  它仍遵守停派、暂停、延迟、完成条件、业务名额与执行槽。拿不到名额时立即报错。
  Python 与 Shell 返回的 ``submitted`` 只是预留，领取时还会复查暂停和取消。
* ``free_dep`` 解除排队节点的 ``trigger``、``time`` 或默认的 ``all``。
  只作用于本节点，重排后失效。它不清除暂停，也不强制占用名额。
* ``requeue`` 重置目标子树的尝试、事件、进度、依赖放行标记和本轮输出。
  手动暂停和声明的参数保留，祖先的汇总状态同步更新。同一运行可以重新打开，
  先前取到的结果保持原值。
* ``force`` 可设置 ``queued``、``complete`` 或 ``aborted``，对组和 Flow
  需显式传 ``recursive=True``。强制排队保留尝试次数、事件与进度。
  设置完成不执行任务，也不生成输出。设置或清除事件用 ``event``。

按日期重复与自动完成
--------------------

在任务、组或 Flow 上设置 ``repeat_date("DAY", "20280228", "20280301")``，
进入每一轮时 ``DAY`` 是八位日期整数。两端都包含，默认每天推进一次，
``step=2`` 表示每两天一次。日期用来枚举业务输入。实际调度仍由 ``at``
指定的 UTC 分钟控制，进入下一轮会清除旧的时间放行标记。

.. code-block:: python

   import takler as tk

   @tk.task
   def calculate(ctx):
       return ctx.repeats["DAY"]

   flow = tk.Flow("archive")
   days = flow.group("days").repeat_date("DAY", "20280228", "20280301")
   item = days.task("work", calculate).complete_when("/archive/days:DAY == 20280229")
   result = tk.run(flow, timeout=10)
   result.raise_for_status()
   assert result.outputs[item.path] == 20280301

* 条件表达式用日期的声明路径。Python 任务从 ``ctx.repeats`` 读取许可中的只读日期，
  Shell 作业从 ``TAKLER_REPEATS`` 读取 JSON 对象。嵌套同名取最近的声明。
  外层自动推进保留内层已经走到的日期。手工重排会将子树的日期都重置为起点。
* ``complete_when`` 成立时跳过未执行的部分。已获许可的任务继续运行，
  组等它们结束后再结算。带有日期重复或父级自动完成的 Shell 作业，
  若子作业先回报终态，需等本机提交命令退出才归还业务名额并推进子树。
  被跳过的任务没有新尝试。重复分支只返回最后一轮的输出。

限制失败重试次数
----------------

默认只运行一次。只对能安全重复执行的 Python 或 Shell 任务调用
``retry(max_tries=3)``。上限包含首次执行，每个重复日期单独计算。
重试重新竞争执行槽和业务名额，沿用已放行的时间和依赖标记，重置任务事件和
进度。实际执行有新的 ``attempt_id``，``try_no`` 从 1 递增。

.. code-block:: python

   import takler as tk

   @tk.task
   def read_input(ctx):
       if ctx.try_no == 1:
           raise OSError("input unavailable")
       return ctx.try_no

   flow = tk.Flow("input")
   job = flow.task("read", read_input).retry(max_tries=2)
   result = tk.run(flow, timeout=10)
   assert result.outputs[job.path] == 2

* Python 回调抛错、Shell 命令确认未能启动或已知作业明确报告失败，可以触发重试。
  回调已成功返回但结果无效或超限时，任务失败且不再调用。
* Shell 终态先于命令退出时，依赖自动重试的失败要等命令退出再结算。
  命令超时、退出非零或失去执行者时，不能由此推断作业没有被受理。
  取消和未决受理不会自动重投。恢复中的对账或直接核销未知尝试只处理原尝试。
* 用 ``api.inspect(job)`` 查看 ``max_tries`` 和当前 ``execution``。
  ``api.status()["metrics"]["retries"]`` 是服务已安排的额外重试总数。
  这是有上限的自动重试。两次执行之间没有内置的退避时间。

核对同一笔业务写入
------------------

尝试编号可以识别一次调用。需要跨重试防止重复写入时，另选稳定的业务键。
以下示例把预报日期和时次作为键，使用独立的 SQLite 表记录投递和尝试。
第一个作业提交事务后故意报告失败，第二个作业发现投递记录并核对创建者。
正常退出时，两种方式都打印 ``2 attempts  1 delivery``。

.. code-block:: bash

   uv run --locked --all-groups python doc/examples/embedded/receipts.py
   uv run --locked --all-groups python doc/examples/embedded/receipts.py --empty

.. literalinclude:: ../../examples/embedded/receipts.py
   :language: python

这里由业务数据库的唯一键约束保证只能插入一次。实际接入外部作业时，
要把成功收据保存在进程退出后还能核对的位置。提交器只需运行受信任的
``job_cmd`` 命令。示例没有验证其他计算节点能否访问脚本或连接回环地址。

检查服务与执行器
----------------

``api.ping()`` 经过写者返回存活、运行与恢复标记，以及业务版本 ``revision``、
检查序号 ``observation`` 和唤醒序号 ``epoch``。它不遍历节点和作业。
``api.status()`` 还会清点各 Flow 及全部在途尝试。需要查找等待位置时使用
``api.diagnostics()``。这些接口在恢复保护期间也可用。

.. code-block:: python

   info = api.diagnostics(limit=64)
   print(info["slots"], info["queue"], info["writer"])
   while True:
       for worker in info["workers"]:
           print(worker["path"], worker["attempt"], worker["waiting_for"])
       if info["next"] is None:
           break
       info = api.diagnostics(after=info["next"], limit=64)

每次查询返回当时的在途作业，最多 256 项。等候项可能在两页之间结束。
``claim`` 等待领取，``callback`` 等待 Python 回调，``command_exit`` 等待提交
命令退出，``child`` 等待原作业回报，``evidence`` 等待迟报或独立终态证据。
名称描述调度器观察到的阶段，不能据此推断外部进程状态。``writer`` 中计时
为纳秒累计数和单次最大值，包括排队时间及写者内部的阻塞时间。

管理端 ``api.inspect("/forecast")`` 在 Flow 根上返回当前 ``handle`` 和
``scheduling``。同一宿主、同一运行的两次读数相减可得到区间工作量。
新一轮启动、替换定义或恢复服务会清零，不计入恢复时重放的工作。

* ``slices`` 是轮到该 Flow 的分片数，``passes`` 和 ``finished`` 分别统计
  启动和走完的遍历，``visits`` 统计访问位置。停派可能中止一轮遍历。
* ``observations`` 统计产生的检查事实，其中 ``limit_waits`` 是被业务名额
  阻塞的次数。``deferred`` 是任务就绪但没有执行槽的次数。重复检查重复计数。
* ``staged`` 包含自动和手工派发，``manual`` 是其中的手工执行数，
  ``inline`` 是内置执行数。``claimed`` 只计成功领取的 Python 或 Shell
  尝试。预约后取消、暂停或尚在排队时，领取数可以小于预约数。

回环管理端的 ``run.wait()`` 由独立线程处理挂起的等待连接，每个连接
单次最多等待 250 ms，业务等待按调用者的 ``timeout`` 继续。等待与控制、
作业回报分开计数。``api.diagnostics()["queue"]`` 中的 ``waiters`` 包含已接纳
但应答尚未发完的等待，``wait_capacity`` 为 64，满时新等待会明确失败并增加
``wait_rejected``。这种失败不会取消 Flow。管理令牌轮换会撤销仍在等待的连接。

分页查看一个固定版本
--------------------

管理端可用当前的定义句柄或运行句柄创建一份只读摘要。省略句柄时包含所有
Flow。树版本相同的两个时间点也可能有不同的最近检查序号。每一页都带上
同一份 ``stamp``，其中有版本、检查序号、服务通知序号和范围。

.. code-block:: python

   import takler as tk

   with tk.Server(listen="127.0.0.1:0") as server:
       flow = tk.Flow("weather")
       flow.noop("ready")
       run = server.begin(server.load(flow))
       run.wait(timeout=10).raise_for_status()
       with server.snapshot(run.handle, ttl=30) as view:
           print(view.stamp)
           for row in view:
               print(row["path"], row["state"], row["observation"])
           with tk.read_snapshot(server.address, token=view.token) as reader:
               for page in reader.pages(limit=64):
                   print(page["start"], len(page["rows"]))

每个节点只包含路径、任务类别、状态、暂停标记、尝试号和实际检查事实。
``observation`` 为 ``None`` 时没有可用的检查事实。检查时刻是该次服务
运行记录的单调毫秒值。其他节点改变条件时，尚未复查的节点仍显示原检查
时间和版本。读操作不会触发依赖求值。这里不包含任务输入、参数、执行凭据、
结果和完整定义，不能用作恢复文件。

每次读取最多 256 行。连接中断后，在有效期内用同一令牌重新连接，
从上一页的 ``next`` 继续 ``reader.pages(start=next_position)``。
到末尾时 ``next`` 为 ``None``。读者令牌只能读取这份摘要，
不允许修改服务、扩大范围或延长有效期。令牌需要保密。
管理端关闭这份摘要后，已经获准读取的页面可以完成，后续请求会失败。
使用 ``with`` 及时释放。摘要和导出共用 4 个名额，默认有效期 30 秒，
最长 60 秒，断线不会续期。到期、服务重启或管理端撤销后需要重新申请，
从头读取新版本。为避免拼接不同版本，客户端不会自动重新申请。

同版详情和分块传输
~~~~~~~~~~~~~~~~~~

摘要与 ``view.detail(path)`` 使用同一个版本。详情包含定义、从当前节点向上的
参数声明、运行信息、Shell 作业的相对文件引用和服务状态。文件引用只是预期位置，
不能证明文件已产生。``runtime["observation"]`` 是最近一次实际检查，当前暂停、
恢复保护或尚未启动也可由 ``runtime["waiting_for"]`` 和 ``paused_at`` 识别。
读取不会重新计算条件。执行器当前占用请查 ``diagnostics()``。

.. code-block:: python

   with api.snapshot(run.handle, parameters=["cycle"]) as view:
       for row in view:
           data = view.detail(row["path"])
           print(data["path"], data["runtime"]["waiting_for"])

参数值默认隐藏。签发时可指定最多 256 个名称，作用于所选范围及其内部的祖先
声明。请只选允许向持有令牌的所有人公开的名称。单 Flow 范围隐藏原始触发
表达式与资源引用，防止透露其他 Flow。任务实参、执行密码、脚本、原始错误
文本和结果不属于详情。管理端可另用 ``inspect`` 或运行结果了解当前错误。

单项详情上限 16 MiB，一次最多 64 KiB。``view.detail_chunk(path, start=0)``
返回 UTF-8 文本、字节偏移、总长度、摘要与下一偏移量 ``next``。断开后在
同一租期内用原读者令牌重连并从 ``next`` 继续。``detail`` 自动取完全部块，
校验版本、长度和 SHA-256。``api.capabilities()["query"]`` 列出字段组和上限。

连续观察与断线重建
------------------

每个读者单独申请 ``api.watch(handle)``。省略句柄时跟踪全树。
下面的脚本读完首版后关闭只读连接，在任务完成后用原凭据和确认位置重连。

.. code-block:: console

   uv run --locked --all-groups python doc/examples/embedded/watch.py
   uv run --locked --all-groups python doc/examples/embedded/watch.py --empty

.. literalinclude:: ../../examples/embedded/watch.py
   :language: python

* 管理端可以直接使用 ``lease.poll()``，也可以把令牌交给一个只读端。
  同一订阅只有一个确认位置。多个读者需要各自的订阅。只读端不能扩展范围，
  不能修改业务。关闭它只断开本端。管理端关闭 ``lease`` 会撤销订阅。
* 首批 ``initial`` 为真，包含范围内完整摘要。以后只列变更路径的最新行。
  ``batch.page()`` 中的 ``hints`` 和增量行逐项对应，区分业务字段变更和检查
  事实更新。服务停启可能只改 ``batch.service``，行数为零。同一路径合并后
  不保留中间状态。依赖于祖先值的详情应在每个新版本重新读取。
* ``poll()`` 返回 ``None`` 表示已追上。未确认时再次调用返回同一批次，
  可从已保存的页偏移继续。读者安装整批数据后再调用 ``batch.ack()``。
  如需从读者进程中断中恢复，在安装数据时一同持久记录 ``batch.id``。
  确认回执丢失时，可用 ``reader.ack(batch_id)`` 再确认同一批。重复确认不会
  跳过后继。旧位置、错序和其他订阅的编号会被拒绝。
* 同时最多 4 个订阅。每份订阅最长 3,600 秒，单批最多保留 60 秒。
  变更历史在活动读者间共享，保留最近最多 131,072 条、按条目和路径计至
  16 MiB。单批最多 32,768 条不同路径，``max_paths`` 可调低。原范围被替换、
  历史有缺口、超过上限或凭据失效时，``tk.WatchReset`` 表示需要释放旧订阅，
  重新取得授权，清空本地副本并完整安装新首批。服务重启不延续订阅。

按版本导出公开详情
------------------

在管理端调用 ``api.export(handle, parameters=["cycle"])`` 固定一个 Flow，
省略句柄时导出全树。参数可见范围与快照相同。每个读者独占一份导出凭据。
导出的 UTF-8 JSON Lines 首行含 ``kind``、``schema_version``、``stamp`` 和
``service``。其后按先序每个节点一行，内容与相同授权和版本的 ``detail``
一致。空树也有首行。公开文件不包含私有运行记录，不能用于恢复。

.. code-block:: console

   uv run --locked --all-groups python doc/examples/embedded/export.py
   uv run --locked --all-groups python doc/examples/embedded/export.py --empty

.. literalinclude:: ../../examples/embedded/export.py
   :language: python

* ``write_to`` 向二进制文件顺序写入，返回版本、总字节数、节点数和 SHA-256。
  从头读取的 ``chunks()`` 在最后一块校验整个内容。保存到临时文件，成功后再
  发布。失败或超时的部分文件不可当作完成结果。
* 单块最多 64 KiB，单项详情最多 16 MiB，整份导出最多 1 GiB。块边界可以切开
  一行，偏移按 UTF-8 字节计。``chunk(start)`` 只能读下一块或重取刚返回的块。
  重连时以同一凭据从已保存的 ``next`` 调用 ``chunks(start=...)``。读到
  ``next is None`` 后，用末块的 ``total_bytes``、``rows`` 和 ``sha256``
  核对含已写前缀的完整文件，行数包含额外一行文件头。
* 最长 60 秒。管理端 ``lease.cancel()`` 或退出上下文可撤销该份导出，
  只读端关闭连接不会取消。撤销前已获准的块可能返回。``status()["snapshots"]``
  给出活动凭据数、其中的导出数、最老活动凭据年龄和仍被占用的版本数。

进程中断与核对
--------------

默认服务只存在于内存中。小规模本机实验可给 ``Server`` 指定
``journal``，将调度操作和派发许可同步写入私有目录。首次启动前用
``Path("run").mkdir(mode=0o700)`` 创建空目录。恢复时明确指定
``recover=True``，使用同版服务、相同的 ``workers`` 和 ``shell_workers``
以及相同任务版本。临时函数和未命名脚本不能用于持久运行。
外部作业需要在原回环地址上报时，恢复时也指定原地址。管理令牌单独管理。

交接前将 ``service.status()["journal"]`` 独立保存在目录之外。替代进程可用
``tk.Server(journal="run", recover=True, expected_journal=record)``
核对实例 ``instance``、最低保存代次 ``generation`` 和最低累计操作位置
``position``。保存点覆盖的操作与尾部操作相加即为当前位置。核对失败时，
服务在修复副本前拒绝交接。这可以发现拿错目录或整套退回较早的备份。
空目录或缺少提交标记 ``head`` 时会报告 ``missing recovery journal file``。
请保留已有文件并核对目录和交接记录。两份数据文件即使完全相同，
也不能代替提交标记。不要在原目录创建新实例或手工补写标记。
外部记录只证明已知下限，不能证明记录之后的外部作业没有执行。
未提供该记录时，仅凭目录内部校验无法发现整套一致的旧副本。

.. code-block:: python

   import takler as tk

   # 保留服务对象，直到所有在途作业都已结束或完成受控交接。
   service = tk.Server(journal="run", recover=True)
   service.register(check, Forecast, publish)
   print(service.status()["missing"])
   for entry in service.status()["flows"]:
       handle = tk.Handle(**entry["handle"])
       run = service.attach(handle)
       for item in run.result().pending:
           print(item["path"], item["attempt_id"])

上例使用同一示例的任务实现。恢复先暂停。已领取许可的执行器可能已产生副作用。
允许原作业凭据迟报。只有查到独立终态证据时，本机所有者才能调用
``service.reconcile(handle, item, evidence=reference, result=value)``
或 ``service.reconcile(handle, item, evidence=reference, abort=reason)``。
即使没有返回值，确认完成也要明确传 ``result=None``。
不要把派生进程退出当作任务完成的证据。核对结果由调用者负责，服务校验
身份、版本和状态，不验证外部系统记录的含义。

没有未决尝试且版本齐全后，调用 ``service.finish_recovery()`` 解除恢复保护。
服务仍暂停，准备好后再 ``service.restart()``。有在途外部作业时，
先 ``service.halt()``，确认没有本地工作线程或命令仍在执行，再用
``service.park()`` 交接。正常结束使用 ``service.close()``。

按清单处理未决作业
~~~~~~~~~~~~~~~~~~

需要核实失联期间的操作时，使用本机 ``service.recovery``。普通管理连接没有
这项权限。下面的示例模拟一次已经交付却没有终态上报的作业。命令以 42 退出，
下一任所有者使用独立交付文件核对原尝试。两种入口使用同一恢复过程。

.. code-block:: console

   uv run --locked --all-groups python doc/examples/embedded/recovery.py
   uv run --locked --all-groups python doc/examples/embedded/recovery.py --empty

.. literalinclude:: ../../examples/embedded/recovery.py
   :language: python

* ``api = service.recovery``，``api.capabilities()`` 给出恢复会话、支持的操作、
  页大小和记录上限。``page = api.inspect(limit=64)`` 返回未决尝试和缺失实现。
  若 ``page["next"]`` 有值，继续调用
  ``api.inspect(start=page["next"], manifest=page["manifest"])``。
  作业迟报、补齐版本、提出取消、核对或再次交权后从第一页重新检查。
* 写入前在服务外记下唯一的 ``operation``，使用 1 至 128 个英文字母、数字、
  点、下划线或短横线。超时后调用 ``api.operation(operation)``。找不到记录时
  会返回 ``None``，仍需核实原请求和外部效果。相同请求重试返回原记录及当前
  进展，变更请求内容后复用编号会被拒绝。每个私有目录最多保留 16,384 条，
  包括简写接口产生的记录。用完前应在结清后切换目录，服务不会自行遗忘旧编号。
* ``api.resolve(item, operation=op, evidence=ref, abort=reason)`` 用于核实
  失败。成功时改用 ``result=value``。证据应为独立记录的引用，避免写入密码。
  回执保留摘要，运行自身的私有日志可含原文。``item`` 取自 ``items`` 中
  ``kind`` 为 ``attempt`` 的一行，绑定原运行、路径、尝试和已知的外部作业号。
* ``api.cancel(item, operation=op, reason=reason, send=adapter)`` 先记录取消意向。
  只有拿到首次持久确认的调用才会在本机执行一次同步 ``adapter(receipt)``。
  适配器应核实 ``receipt["target"]`` 中的原身份，不能按路径取消当前作业。
  省略 ``send`` 时只登记意向，``delivery`` 为 ``recorded``。
  ``unknown`` 表示尚不确定是否发出，``returned`` 表示适配器已返回。
  回执丢失、回调抛出异常或进程中断时不会补发。请核实站点记录。
  原作业上报或取得独立终态后才会释放名额，此时 ``verified`` 为真。
  ``completed`` 为真表示作业最终成功，包括取消请求发出后仍成功的情形。
* ``api.confirm`` 仅确认当前的空清单。显式确认后要用同一编号调用
  ``service.finish_recovery(confirmation=op)``。再次中断后仍可查原记录，
  要解除新一轮保护需重新核实。最后单独调用 ``service.restart()``。

私有日志的保存范围
~~~~~~~~~~~~~~~~~~

日志目录包含凭据、任务数据和结果，只能由服务用户访问。默认作业目录也在其中。
第一项保存私有树状态、任务版本、运行句柄和在途尝试。恢复会重新绑定依赖，
核对资源占用，随后按原顺序重放增量。只有同一构建能用于交接。历史版本
使用的旧日志头不能直接打开。请用原构建核清全部在途后在新目录开始新运行。
两个日志副本各有 1 GiB 上限，``service.status()["journal"]`` 显示每份的字节数、
上限和修复记录。若进程恰好在落盘时中断，恢复时可以补齐已提交且没有发放
新许可的最后一次调度检查。服务先核对记录类型、原有字节和完整摘要。
``completed_bytes`` 的 ``primary`` 和 ``backup`` 分别记录本次启动补齐的字节数。
这一步不会重试任务，已经发出许可的尝试仍需核对结果。

保存点与增量
~~~~~~~~~~~~

从本机 Python 所有者启动一次后台保存，也可以等待自动保存。以下代码在已有私有
目录上建立新服务，目录须为空。服务重启时仍应传入原执行槽数和 ``recover=True``。

.. code-block:: python

   with tk.Server(journal="run", checkpoint_bytes=64 * 1024**2) as service:
       flow = tk.Flow("model").parameter("cycle", "first")
       flow.noop("prepare")
       run = service.begin(service.load(flow))
       run.wait(10).raise_for_status()
       save = service.checkpoint(wait=False)
       service.set_parameter(flow, "cycle", "second", expected=run.handle)
       current = service.wait_checkpoint(save["generation"], timeout=30)
       print(current["through"], current["tail_records"])

* ``checkpoint()`` 默认等待完成。已有一次保存时返回该次的代次和切点，
  之后确认的写入会保存在增量中。等待超时不会取消后台保存。
  ``status()["journal"]`` 中的 ``pending`` 表示正在保存的切点，
  ``generation`` 是当前已发布代次，``through`` 是首帧覆盖的操作数。
  ``image_bytes`` 与 ``tail_bytes`` 相加等于当前每份文件的长度。
  关停或交接会等待正在运行的保存。管理连接无法发起保存。
* 增量达到 128 MiB 或 65,536 条记录时自动保存。可用 ``checkpoint_bytes``
  将字节阈值改为 4 KiB 到 256 MiB。首帧正文上限 512 MiB。单个已接收的
  操作可以跨过阈值。后台编码期间再增加 8 MiB 或 8,192 条时，写者会等
  这次保存完成。保留足够空间同时容纳新旧两对副本、提交标记和作业文件。
* 服务先固定树与执行器状态，后台校验可重建性并同步、回读两份文件。
  写者核对两份新增记录并补入新文件，同步后切换提交标记，最后移除旧文件。
  公开读者只持有内存版本。外部程序若在旧数据文件上持有共享文件锁，
  轮换会失败。操作目录只能由一个服务独占。

同步落盘和增量回放仍有开销。写入失败时该所有者停止放行。
若任一副本超出提交位置、有待确认的提交或两个副本都无法核对，
保留原目录和独立收据，暂停提交。只使用一个工作目录的一个所有者。
拷贝目录后并行启动两个实例或退回旧目录会失去唯一提交保证。

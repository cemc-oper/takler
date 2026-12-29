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
``exc.run.client``。取消协程等待也保留原任务。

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
* ``job_cmd`` 为站点配置的提交命令。在每个独立尝试目录中用 ``/bin/sh -c``
  执行一次，脚本位置由 ``"$TAKLER_JOB"`` 提供。按需在 ``environment`` 中
  设置站点变量。提交器可以换成站点包装命令。名称、退出码和第三方文件格式
  都不能代替作业自身的上报。只有能连回本机回环地址的作业适用此实验入口。
* ``with tk.child()`` 使用当前尝试的凭据。进入时上报开始，正常退出上报完成，
  异常退出上报中止。纯 Shell 脚本也可用
  ``"$TAKLER_PYTHON" -m takler.embedded.report init`` 和对应的
  ``event``、``meter``、``complete``、``abort`` 子命令。
  避免记录环境、打开 Shell 调试输出或将管理令牌传入任务。
* 缺省使用临时作业目录，服务正常关闭时清理。要留下脚本和日志，
  请在 ``tk.Server(job_root=...)`` 中指定已有的私有目录。
  已派生后退出非零或超时会保留业务占用。若尚无子任务回报，等待返回
  ``uncertain`` 和 ``pending_run``。先核对外部记录，禁止据此自动重投。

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
       flow = tk.Flow("health")
       flow.noop("ready")
       handle = client.load(flow)
       run = client.begin(handle)
       run.wait(timeout=10).raise_for_status()

``load`` 不会自动开始，``begin`` 返回本轮句柄。关闭客户端连接不会停止服务。
在空服务终端按 Ctrl+C 停止继续派发，等待已接手的任务结束后退出。

用一个 Python 文件运行和恢复工作流
======================================

在 :doc:`index` 安装完服务端并激活虚拟环境后，留在 takler 仓库根目录。
本例只需要本机的 POSIX Shell 和随包安装的 ``takler-client-py``。服务仅监听
本机回环地址，系统分配空闲端口。每次运行使用新建的临时目录，退出时自动清理。

先在 Python 中定义一个 Flow，再让同一个进程启动服务。

.. code-block:: bash

    python doc/examples/getting_started/first_workflow.py

在输出中找到以下三行。第一行来自客户端查询，第二行来自重启后恢复的任务，
最后一行来自作业写入的文件。

.. code-block:: text

    /demo/hello complete
    Restored /demo/hello complete
    Hello from Takler

接着试一次先启动空服务，再让客户端提交工作流。

.. code-block:: bash

    python doc/examples/getting_started/first_workflow.py --empty

两次运行的三行结果相同。两条路径都在同一 Python 进程创建
``TaklerServer``。选项 ``--empty`` 只决定在什么时候、通过什么方式加入工作流。

* 预装时，``server.add_flow(flow)`` 挂接原 Python 对象，``flow.begin()`` 让任务进入调度。
* 空服务启动后，客户端用 Load 加载导出的定义，再发 Begin。只加载时任务等待开始。
* 两者都使用 ``async with server``。进入上下文后可以读到实际的 ``server.port``。
  同步客户端调用交给 ``asyncio.to_thread``，让事件循环继续处理请求。

作业如何完成
------------

``ShellScriptTask`` 运行本机脚本。脚本读取本次提交的任务路径和执行标识，
发送 Init，向文件追加一行问候，然后发送 Complete。脚本只展示成功路径，
需要处理异常退出时请继续阅读 :doc:`understanding-includes`。
保持脚本跟踪关闭，避免作业凭据写入日志。

停止和恢复
----------

退出第一个上下文时服务停止并保存检查点。先确认
``shutdown_checkpoint_ok``，再用同一路径创建一个新的服务对象。
启动时恢复的工作流优先于预装定义。本例核对任务的执行标识，直接读取结果，
无需再次 Begin。恢复时请先检查服务状态及暂停原因，再决定是否恢复调度。
需要保留运行数据时，把临时目录换成自己独占且具备写权限的持久目录。

只需常驻服务时可调用 ``await server.serve()``。已经添加并启动工作流、
希望全部完成后就退出时可调用 ``await server.serve(until_complete=True)``。
这两种写法都不会隐式 Begin 或解除暂停。未开始或失败的任务可能使等待持续，
需要限定运行时间时可像下面的示例一样使用 ``asyncio.timeout``。

已有常驻服务时，可以独立等待所选分支。:doc:`/guide/results` 沿用本例的
创建函数，在提交前只读预检，运行中用专用读者等待，最后单独检查业务文件。

完整脚本
--------

.. literalinclude:: /../examples/getting_started/first_workflow.py
   :language: python
   :linenos:

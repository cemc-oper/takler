启动服务
=========

工作流需要在 takler 服务中才能自动运行，takler 可以将工作流定义和 takler 服务启动集成到同一个脚本文件中。

服务在 Python 的 asyncio 事件循环中处理客户端请求和工作流调度。Python
负责启动、停止和执行作业，进程内的 Rust 核心维护调度状态。

基本步骤
-------------------------

使用 takler 运行单个工作流的基本步骤：

* 创建工作流
* 创建 takler 服务对象，添加工作流到服务
* 启动服务

修改 Python 脚本
----------------

修改 **test.py** 文件：

.. literalinclude:: /../examples/getting_started/step3_start_server.py
    :language: python
    :linenos:

脚本将本机回环地址同时用于本机作业连接和服务监听。
``server.add_flow(flow)`` 保留原工作流对象。随后 ``await server.serve()``
启动服务并持续运行。这里特意留到下一节之后再通过客户端执行 Begin。
希望直接调度时，可以在挂接后调用 ``flow.begin()``。

运行 takler 服务，直到服务被终止
* 31：创建 takler 服务对象 ``server``
* 32：将工作流 ``flow`` 添加到 takler 服务 ``server``
* 33：运行异步函数 ``run_takler``，直到函数运行结束，即 takler 服务被终止

运行 takler 服务
-----------------

执行 **test.py** 代码，启动并运行 takler 服务

.. code-block:: bash

    python test.py

首次使用空目录时，脚本会先打印工作流树。

.. code-block:: text

    |- test [unknown]
      |- t1 [unknown]

服务默认使用端口 ``33083``。状态变化和内置时间到点会触发依赖检查，
默认每 10 秒另做一次巡检。详见 :doc:`/operation/scheduling`。首次运行时工作流
尚未 Begin，任务不会自动提交。请保留这个终端，在另一终端激活同一环境
并使用客户端。完成练习后按 Ctrl+C 正常停止，检查日志中的最后一次保存结果。
用同一路径再次启动会优先恢复检查点，重新做练习时可使用新的教程目录。

练习
------

1. 修改 **test.py**
2. 运行 **test.py**，检查命令行输出

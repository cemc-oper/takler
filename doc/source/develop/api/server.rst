服务端
======

Python 应用可以从 ``takler.server`` 导入 ``TaklerServer``。
在同一进程中挂接工作流和等待客户端加载都使用这个服务类。
完整示例见 :doc:`/tutorial/getting-started/first-workflow`。

.. autoclass:: takler.server.TaklerServer
   :members: add_flow, add_flows, serve, start, run, stop, port

在已有事件循环中可用 ``async with server`` 管理启动和停止。手动启动时，
先调用 ``await server.start()``，再调用 ``await server.run()``。
每次重启都应创建一个新的实例。下文介绍服务的内部实现，这些模块的接口仍可能调整。
生成的 gRPC stub 以 ``takler.proto`` 与 :doc:`/develop/protocol` 为准。

一次添加多个工作流
------------------

已准备好一组定义时，可以在启动前调用 ``server.add_flows(flows)``。
它一次注册整组对象，检查跨工作流的绝对触发器路径和共享限额引用。
下面的消费者依赖生产者，给出的顺序不影响引用解析。

.. code-block:: python

    from takler.core import Flow
    from takler.server import TaklerServer

    producer = Flow("producer")
    producer.add_limit("worker", 1)
    producer.add_task("gate").add_event("ready")
    consumer = Flow("consumer")
    job = consumer.add_task("job")
    job.add_trigger("/producer/gate:ready == set")
    job.add_in_limit("worker", "/producer")

    server = TaklerServer()
    registered = server.add_flows([consumer, producer])
    for flow in registered:
        flow.begin()

返回值按输入顺序保留原 Python 对象。注册失败时服务不会接收其中任何一个
工作流。已有同名定义时请用 Replace。需要边构建边添加节点时，可继续
使用 ``server.add_flow("name")``。批量注册是同步操作，建议在启动监听前完成。
已在接收请求的大型服务可通过客户端 Load 逐条提交完整定义。

调度与网络服务
--------------

``Scheduler`` 是调度主循环的载体； ``ServerTransport`` 是服务端
transport 的挂载点抽象（ M3 任务 6 ）， ``GrpcTransport`` 是其 gRPC 实
现，只做 pb2 ↔ DTO 转换与监听生命周期； ``HttpTransport`` 是其 HTTP
实现（ M3 任务 7 ，由 ``takler[http]`` extra 提供，信封 JSON 进出）；
``CommandHandlers`` 是传输中立的命令 handler 层，承载异常边界、
error_code 映射与控制命令审计。机制见 :doc:`/develop/architecture` 。

.. automodule:: takler.server.scheduler
   :members:

.. automodule:: takler.server.handlers
   :members:

.. automodule:: takler.server.transport
   :members:

.. automodule:: takler.server.grpc_transport
   :members:

.. automodule:: takler.server.http_transport
   :members:

鉴权与僵尸检测
--------------

``auth`` 模块负责凭据解析、权限分级与拒绝分类； ``zombie`` 模块实现
Z1/Z2/Z3 僵尸判定。语义见 :doc:`/operation/security` 与
:doc:`/operation/zombie` 。

.. automodule:: takler.server.auth
   :members:

.. automodule:: takler.server.zombie
   :members:

审计、检查点与 TLS
------------------

.. automodule:: takler.server.audit
   :members:

.. automodule:: takler.server.checkpoint
   :members:

.. py:class:: takler.server.recovery.evidence.History

   单次读取的受信历史。``issue`` 非空时禁止据此放行。原始作业绑定和
   前缀摘要留在服务内，不能透传给监控或客户端。

.. py:class:: takler.server.recovery.reconcile.Manifest

   当前会话的核对结果，包含来源、修订、覆盖上界、整体阻断原因和逐项差异。
   ``unresolved`` 为整体问题和未决条目的总数。核对步骤见
   :doc:`/operation/reconciliation`。

.. automodule:: takler.server.tls
   :members:

连接配置
--------

``connect_config`` 定义 ``.takler_connect.json`` 的 pydantic 模型与环
境变量解析，配置项全表见 :doc:`/operation/reference` 。

.. automodule:: takler.server.connect_config
   :members:

协议错误码
----------

``error_code`` 模块在 M3 任务 4 迁入了传输中立的 ``takler.protocol``
包，收录于 :doc:`/develop/api/protocol` 。

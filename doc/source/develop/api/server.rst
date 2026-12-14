服务端
======

Python 应用可以从 ``takler.server`` 导入 ``TaklerServer``。
在同一进程中挂接工作流和等待客户端加载都使用这个服务类。
完整示例见 :doc:`/tutorial/getting-started/first-workflow`。

.. autoclass:: takler.server.TaklerServer
   :members: add_flow, serve, start, run, stop, port

在已有事件循环中可用 ``async with server`` 管理启动和停止。手动启动时，
先调用 ``await server.start()``，再调用 ``await server.run()``。
每次重启都应创建一个新的实例。下文介绍服务的内部实现，这些模块的接口仍可能调整。
生成的 gRPC stub 以 ``takler.proto`` 与 :doc:`/develop/protocol` 为准。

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

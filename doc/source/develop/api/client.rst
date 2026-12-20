客户端
======

本页收录 Python 客户端包 ``takler.client`` 的编程接口。命令行用法见
:doc:`/guide/cli` ；协议层面的语义（超时、重试窗口、凭据 metadata ）
见 :doc:`/develop/protocol` 。

服务客户端
----------

``TaklerServiceClient`` 封装原有命令和 R2 查询方法；
重试与凭据在内部装配，调用方只需要 host 与 port 。
``query_snapshot`` 完整读取指定范围后返回只读摘要，``query_detail``
按需取得独立实时采样的详情。长期连接可使用对应 ``run_query_*`` 方法。
``query_since(snapshot)`` 读取同一查询的摘要增量并在全批成功后原子推进
revision。长期连接使用对应 ``run_query_*`` 方法。局部失效写入结果的
``stale_scopes``；reset 抛出带范围的 ``QueryResponseError``。高层
``query_sync`` 与 CLI ``sync`` 会重建陈旧范围的完整视图。缓存只在
当前客户端进程内有效，不提供跨重启视图缓存。
``since`` 的成功读取会续期实时详情范围授权；详情收到
``snapshot_expired`` 时当前视图标为陈旧，调用方应重读选定范围。
具体预算和错误处理见
:doc:`/guide/query`。

线路相关的一切 —— 连接生命周期、请求/响应编码、凭据 metadata 、重
试循环 —— 都在 ``ClientTransport`` 抽象（ ``takler.client.transport``
）后面：默认实现是 gRPC 的
``takler.client.grpc_transport.GrpcTransport`` ，HTTP 实现
``takler.client.http_transport.HttpTransport`` 随 ``takler[http]``
extra 提供（ M3 任务 8 ）。命令方法只收发
``takler.protocol`` 的 DTO 与 payload 字典，不接触生成类。

使用哪种 transport 由 ``resolve_transport`` 的优先级链决定：显式参数
> Connect_Config ``server`` 段的 ``transport`` 字段 >
``TAKLER_TRANSPORT`` 环境变量 > gRPC ；选中的实现由
``build_client_transport`` 惰性导入构造，未安装 extra 时给出指明
``takler[http]`` 的报错。两种 transport 的凭据由同一个
``build_credential_pairs`` 构建（ gRPC metadata 键即 HTTP header
名），重试走同一个 ``run_with_retry`` 循环，因此重试窗口、退避、异
常类型与退出码在两种 transport 下完全一致。

.. autosummary::
   :toctree: generated

   takler.client.TaklerServiceClient
   takler.client.transport.ClientTransport
   takler.client.grpc_transport.GrpcTransport
   takler.client.http_transport.HttpTransport
   takler.client.transport.resolve_transport
   takler.client.transport.build_credential_pairs
   takler.client.transport.build_client_transport

恢复操作
--------

通过 ``TaklerServiceClient.recovery`` 先查询服务能力，再读取清单、
处置单项差异、核准或查询历史结果。每次调用独立打开和关闭传输，
无自动重发。超时后用原请求编号查询，见 :doc:`/operation/reconciliation`。

.. autosummary::
   :toctree: generated

   takler.client.recovery.RecoveryClient

完整监控
--------

通过 ``TaklerServiceClient.open_monitor()`` 创建独立读者。用
``session.snapshot()`` 一次取出匹配的状态和视图。视图在本地校验后整体
发布，``confirming`` 表示仍在等待服务确认。调用方应及时释放旧视图，
退出时关闭会话。首读、增量、继承和共享编码的开销见
:doc:`/develop/monitor-performance`。

.. autosummary::
   :toctree: generated

   takler.client.monitor.MonitorSession
   takler.client.monitor.MonitorStatus
   takler.client.monitor_view.MonitorView
   takler.client.monitor_view.MonitorNode
   takler.client.monitor_view.MonitorCheck

.. autoclass:: takler.protocol.monitor_v1.Selection

.. autoclass:: takler.protocol.monitor_v1.Position

预检和等待结果
--------------

检查定义时显式导入 ``takler.preflight``。只把 ``PreflightReport.ok``
为真的结果当作全部通过。等待指定任务使用 ``takler.client.results``。
结果也可以是观察超时或中断。调用方式、退出码示例和边界见
:doc:`/guide/results`。

.. autosummary::
   :toctree: generated

   takler.preflight.preflight
   takler.preflight.PreflightReport
   takler.preflight.JobCheck
   takler.preflight.Finding
   takler.client.results.ResultTarget
   takler.client.results.TaskEvidence
   takler.client.results.ResultSample
   takler.client.results.WaitResult
   takler.client.results.wait_for_result

凭据
----

``takler.client.credentials`` 解析 child 与 operator 两类凭据：环境变
量名与 metadata 键的全表见 :doc:`/operation/reference` 。

.. autosummary::
   :toctree: generated

   takler.client.credentials.current_user_name
   takler.client.credentials.resolve_ca_file
   takler.client.credentials.resolve_server_name
   takler.client.credentials.resolve_secret_file
   takler.client.credentials.read_first_secret

重试
----

``takler.client.retry`` 实现 :doc:`/develop/protocol` 的超时与重试契
约： ``CommandKind`` 区分三类命令， ``RetryPolicy`` 记账重试窗口，
``backoff_seconds`` 给出退避序列， ``resolve_retry_window`` 叠加
``TAKLER_TIMEOUT`` 环境变量的覆盖。重试循环本身是 transport 无关的
``run_with_retry`` ：每种 transport 把自己的线路失败（ gRPC 状态
码、HTTP 状态码、连接错误）映射为 ``FailureVerdict`` ，循环按
``FailureCategory`` 决定重试、抛出映射异常还是 ``TransportError``
（ M3 任务 8 ）。

.. autosummary::
   :toctree: generated

   takler.client.retry.CommandKind
   takler.client.retry.RetryPolicy
   takler.client.retry.backoff_seconds
   takler.client.retry.resolve_retry_window
   takler.client.retry.FailureCategory
   takler.client.retry.FailureVerdict
   takler.client.retry.run_with_retry

退出码
------

``takler.client.exit_code`` 把 ``ServiceResponse.flag`` 分类码或本地
异常翻译成进程退出码（ ``0`` / ``1`` / ``3`` / ``4`` ），对照表见
:doc:`/operation/reference` 。

.. autosummary::
   :toctree: generated

   takler.client.exit_code.exit_code_for_error_code
   takler.client.exit_code.exit_code_for_exception

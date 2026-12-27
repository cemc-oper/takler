架构总览
========

本页给新贡献者一张全局地图： takler 由哪几个进程组成、代码按什么方向
分层、服务端进程内部如何组装，以及一次作业从提交到 ``complete`` 走过
的完整路径。 ``core`` 包内部的设计决策单独在 :doc:`core-design` 展开。

进程视图
--------

一次典型的部署里有三类进程：

.. mermaid::

    flowchart LR
        subgraph clients["客户端进程（任意多台机器）"]
            CLI["takler-client-py<br/>（Python CLI ）"]
            TUI["takler-tui"]
            GO["takler_client<br/>（Go 客户端）"]
        end
        subgraph server["服务端进程（takler-server ）"]
            GRPC["GrpcTransport<br/>（gRPC 服务）"]
            HTTP["HttpTransport<br/>（HTTP 服务， M3 可选）"]
            SCHED["Scheduler<br/>（调度主循环）"]
            CKPT["CheckpointManager<br/>（周期快照）"]
        end
        JOB["作业进程<br/>/bin/sh -c 派生"]

        CLI -- "gRPC / HTTP" --> GRPC
        CLI -- "gRPC / HTTP" --> HTTP
        TUI -- "gRPC / HTTP" --> GRPC
        TUI -- "gRPC / HTTP" --> HTTP
        GO -- "gRPC / HTTP" --> GRPC
        GO -- "gRPC / HTTP" --> HTTP
        GRPC --> SCHED
        HTTP --> SCHED
        SCHED -- "派生子进程" --> JOB
        JOB -- "child 命令<br/>（gRPC / HTTP 上报）" --> GRPC
        JOB -- "child 命令<br/>（gRPC / HTTP 上报）" --> HTTP
        CKPT -.->|"读写快照文件"| DISK[("takler.check")]

* **服务端进程** 是唯一持有节点树真源的进程。同一个 ``asyncio`` 事件
  循环里跑着几个服务： gRPC 服务（ ``GrpcTransport`` ）响应请求——配
  置 ``connect.yaml`` 的 ``server.http`` 小节后（ M3 ，需
  ``takler[http]`` extra ）， HTTP 服务（ ``HttpTransport`` ）在独立
  端口响应同一批命令，两个 transport 共用调度器、鉴权判定层与审计日
  志； ``Scheduler`` 主循环默认每 ``10`` 秒推进一次依赖解析、
  ``CheckpointManager`` 周期性把节点树写成快照文件。
* **客户端进程** 把运维命令（ ``requeue`` / ``suspend`` / ``show`` 等）
  翻译成 RPC；命令行完成单次读取后退出，TUI 保留只读摘要视图、按需
  读取详情并定时刷新。三个客户端共享同一份 proto 契约，
  见 :doc:`/guide/cli` 。Python 客户端的命令面之下是 transport 抽象
  （ ``ClientTransport`` ）：默认 gRPC ，选择 ``http`` （
  ``server.transport`` / ``TAKLER_TRANSPORT`` ）后同一套命令改走
  HTTP 服务端口，TUI 自身不感知协议（ M3 任务 8 ）。
* **作业进程** 由服务端用 ``/bin/sh -c`` 派生，是服务端机器上的子进程
  。它与服务端的唯一联系是脚本里 ``head.takler`` / ``tail.takler``
  调用的 child 命令（ ``init`` / ``complete`` / ``abort`` /
  ``event`` / ``meter`` ）—— 这些命令本身就是一次 takler-client-py
  调用，带着渲染时注入的地址（ ``TAKLER_HOST`` / ``TAKLER_PORT`` ）与
  一次性作业口令（ ``TAKLER_PASS`` ）回连服务端（这些变量的生成规则
  见 :doc:`/guide/variables` ）。服务地址与口令在
  **渲染时写死** 进作业文件，这是「作业在跑但状态不动」一类运维问题的
  根源（见 :doc:`/operation/troubleshooting` ）。

包分层
------

代码按职责分层；网络和调度逻辑不进入 core。节点序列化入口局部委托给
``takler.serialization`` 注册表/codec，后者负责组装 core 与内建任务类型；
``takler.schema`` 不导入执行对象：

.. mermaid::

    flowchart TD
        TUI["takler.tui<br/>终端界面"]
        CLIENT["takler.client<br/>CLI 与服务调用封装"]
        SERVER["takler.server<br/>服务组装 / 调度 / RPC / 快照 / 安全"]
        TASKS["takler.tasks<br/>任务类型实现（shell ）"]
        CORE["takler.core<br/>节点树 / 状态 / 表达式 / 序列化"]
        BASE["takler.exceptions · takler.constant<br/>takler.visitor · takler.logging"]

        TUI --> CLIENT
        TUI --> QUERY["takler.query<br/>纯数据查询视图"]
        CLIENT --> QUERY
        CLIENT -.->|"复用 stub 与配置模型"| PROTO["takler.server.protocol<br/>takler.server.connect_config"]
        SERVER --> CORE
        SERVER --> PROTO
        TASKS --> CORE
        CORE --> BASE
        TASKS --> BASE
        SERVER --> BASE
        CLIENT --> BASE

各层的职责边界：

.. list-table::
    :header-rows: 1
    :widths: 22 78

    * - 包
      - 职责与边界
    * - ``takler.core``
      - 领域模型： ``Bunch`` / ``Flow`` / ``NodeContainer`` / ``Task``
        的节点树，状态与传播，触发器表达式，限额、事件、标尺、 repeat 、
        时间依赖， ``to_dict`` / ``from_dict`` 序列化。**不知道** 网络、
        进程与文件提交的存在 —— 它能脱离服务端单独实例化与驱动（例如单元测试）。设计细节见
        :doc:`core-design` 。
    * - ``takler.tasks``
      - ``Task`` 的具体实现，目前只有
        :py:class:`~takler.tasks.shell.ShellScriptTask` ：把
        「运行任务」落实为渲染脚本、写作业文件、派生 ``/bin/sh -c``
        子进程。受信任的内建注册表显式导入 ``ShellScriptTask``，
        文档中的类型 ID 不触发模块导入（见 :doc:`core-design`）。
    * - ``takler.server``
      - 服务端的一切： ``TaklerServer`` 组装与生命周期、 ``Scheduler``
        主循环与全部 ``run_command_*`` 操作、 ``GrpcTransport`` 的
        gRPC 适配与监听生命周期、 ``HttpTransport`` 的 HTTP 适配与
        uvicorn 生命周期（ M3 ， ``takler[http]`` ）、
        ``CommandHandlers`` 的传输中立命令处理
        （异常边界、 error_code 映射、控制命令审计）、 ``ServerTransport``
        挂载点抽象、快照、鉴权（ ``AuthGate`` 判定层 + gRPC
        ``AuthInterceptor`` / HTTP 依赖注入两处适配）、 zombie 判定、审计、
        ``connect.yaml`` 模型。 ``server.protocol`` 子包放 proto 生成的
        stub 与 pb2 ↔ DTO 编解码。
    * - ``takler.client``
      - Python 客户端： Typer 命令行、 ``TaklerServiceClient`` 的
        channel / 重试 / 凭据装配、退出码与 stderr 契约。它 **复用**
        ``takler.server.protocol`` 的 stub 与
        ``takler.server.connect_config`` 的配置模型 —— 协议与配置文件
        的 schema 在仓库里只有一份，所有客户端共享同一契约。
        ``show`` 的输出由 ``takler.query`` 解析为纯数据视图，再由
        ``takler.visitor.print_show`` 排版，不导入或构造执行类型。
    * - ``takler.tui``
      - 终端界面，建立在 ``takler.client.service_client`` 之上；轮询
        ``show`` 并与 CLI 共用纯数据视图，菜单按 ``node_kind`` 与路径工作。
    * - 基础层
      - ``takler.exceptions`` 的异常体系（ ``error_code`` 映射的输入
        ，见 :doc:`/operation/reference` ）、 ``takler.constant`` 的
        默认地址、 ``takler.visitor`` 的树遍历工具、
        ``takler.logging`` 的日志子系统。它们不 import 任何 takler
        上层包（ ``visitor`` 只依赖 ``core.node`` ）。

服务端进程的组装
----------------

``takler-server`` 的入口（ ``takler.server.cli`` ）刻意做得很薄：解析
命令行与 ``connect.yaml`` ，构建 ``TaklerServer`` 后交给
``asyncio.run`` 。所有装配都在 ``TaklerServer.__init__`` 里完成 ——
``AuditLogger`` 、 ``AuthInterceptor`` 、 ``ZombieDetector`` 、
``Scheduler`` 、 ``GrpcTransport`` 、 ``CheckpointManager`` 与唯一的
``Bunch`` ：

.. mermaid::

    flowchart TD
        TS["TaklerServer"]
        TS --> AL["AuditLogger<br/>审计记录"]
        TS --> AI["AuthInterceptor<br/>gRPC 鉴权拦截器"]
        TS --> ZD["ZombieDetector<br/>Z1 / Z2 / Z3 判定"]
        TS --> SCHED["Scheduler<br/>主循环 + run_command_*"]
        TS --> SVC["GrpcTransport<br/>RPC 处理器"]
        TS --> CM["CheckpointManager<br/>恢复 + 周期快照"]
        ZD --> SCHED
        SCHED --> BUNCH[("Bunch<br/>（core 节点树）")]
        SVC --> SCHED

启动顺序是契约（ ``TaklerServer.start`` ）：配置日志 → 检查 umask
（必须在任何线程 / 任务出现之前） → 校验安全配置（不可用即启动失败，
见 :doc:`/operation/security` ） → 从快照恢复节点树（必须在主循环
存在之前，见 :doc:`/operation/checkpoint` ） → 依次启动调度器、
gRPC 服务、周期快照任务。

两条贯穿运行期的主线：

* **RPC 主线** ： gRPC transport ``GrpcTransport`` 只做 pb2 ↔ DTO 转换
  （ ``takler.server.protocol.adapter`` ），命令本身交给传输中立的
  ``CommandHandlers`` （ ``takler.server.handlers`` ）：每个命令都把
  调用 ``Scheduler`` 的那段代码包在 ``CommandHandlers._handle_command``
  里 —— 这是命令的异常边界：正常路径原样返回；异常路径按异常策略
  记日志、转成 ``flag != 0`` 的 ``ServiceResponse`` （ ``flag`` 取值
  见 :doc:`/operation/reference` 的 error_code 表），控制命令另写一
  条审计记录（见 :doc:`/operation/audit` ）。 ``Scheduler`` 的
  ``run_command_*`` 公开接口收发 ``takler.protocol`` 的 DTO。
* **调度主线** 由 ``Scheduler.main_loop`` 在同一事件循环内等待变更、
  日历截止、提交名额和停机信号。最外层写入结束才交付合并请求。
  Rust 的调度提示不依赖查询历史。状态批次覆盖所有已开始的 Flow，
  仅命令名额归还时可以只复核等待队列。巡检和内置分钟到点才主动推进时钟。
  进入分片前复核定义及服务状态，异常隔离见 :doc:`/operation/resilience`。

服务绑定后，Rust 的 ``LiveCore`` 持有实时状态，Python 保留节点对象和同步钩子。
内置检查由原生游标驱动。自定义 ``resolve_dependencies`` 接管对应子树，
``ShellRunner`` 在 Python 事件循环上执行本地提交命令。

每个 Flow 保留一个游标。若在扫描过程中收到新请求，记录一次后续重检。
每片在写锁内提交变更，释放锁后让出事件循环。默认宿主预算为 16 个位置，
新分片的首次纯原生调用最多检查 1,024 个位置。每次返回宿主后检查约 5 毫秒的时间预算。
同步扩展、渲染和发布可能超过这个预算。内部连续重检达到 8 次时，
后续内部通知的合并时间可延至 200 毫秒，外部请求仍可提前唤醒。

一次作业的完整路径
------------------

把两条主线与一个作业进程串起来，就是新贡献者最常问的「一次 job 从
提交到 ``complete`` 都经过了哪」：

.. mermaid::

    sequenceDiagram
        participant OP as 运维客户端
        participant SVC as GrpcTransport
        participant SCH as Scheduler
        participant TASK as Task（core ）
        participant JOB as 作业进程

        OP ->> SVC : load / begin
        SVC ->> SCH : run_command_load / run_command_begin
        SCH ->> TASK : 注册定义并调用 flow.begin
        loop 变更、周期巡检或内置时间到点
            opt 需要推进日历
                SCH ->> TASK : update_calendar
            end
            SCH ->> TASK : 分片检查依赖及提交容量
            opt 内置自动 Shell 取得名额
                TASK ->> TASK : before_run 后授权
                TASK ->> TASK : 渲染脚本并登记命令
                TASK -->> SCH : after_run 进入 submitted
                TASK ->> JOB : 获得进程槽并复核身份后派生
            end
        end
        JOB ->> SVC : init（child 命令，带 TAKLER_PASS ）
        SVC ->> SCH : run_command_init（先过 zombie 判定）
        SCH ->> TASK : node.init → active，状态沿树 swim 上溯
        Note over JOB : 作业体运行，event / meter 同理上报
        JOB ->> SVC : complete
        SVC ->> SCH : run_command_complete
        SCH ->> TASK : node.complete → complete，swim 上溯、释放限额令牌

要点：

* **自动提交** 由主循环触发，显式 ``run`` 在控制命令中直接执行。
  内置自动 Shell 在准备身份前取得命令名额，实际派生还需可用的进程槽。
  见 :doc:`/guide/job-management`。
* **作业上报** 通常驱动 ``submitted`` → ``active`` → ``complete`` 或
  ``aborted``。服务端不轮询外部作业。上报先过 ``ZombieDetector`` 的判定（ Z1 / Z2 /
  Z3 ，见 :doc:`/operation/zombie` ），通过才写节点；写完沿父链
  swim 上溯重算容器状态（传播规则见 :doc:`core-design` ）。
* **快照与此正交** ： ``CheckpointManager`` 按间隔把 ``Bunch`` 序列化
  落盘，不参与上面任何一步；恢复时地址不一致的处理见
  :doc:`/operation/checkpoint` 。

相关页面： 节点树、状态与表达式的包内设计 :doc:`core-design` ；面向
使用者的作业生命周期细节 :doc:`/guide/job-management` ；状态机语义
:doc:`/guide/node-status` 。

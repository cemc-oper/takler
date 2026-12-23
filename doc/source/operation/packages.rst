选择安装包与离线核验
====================

只定义 Flow、运行 Python 命令或读取远端服务时，可以只装 ``takler``。
需要加速初始摘要时选 ``takler[native]``，部署服务时选 ``takler[server]``。
这两个选项都安装同一个 ``takler-core-native==0.1.6``。同时选择也只装一份。
原生客户端具备创建调度器的能力，读摘要时不会创建 ``LiveCore`` 或启动服务。
需要从环境中排除调度绑定时，使用纯客户端。

.. list-table:: 安装示例使用的角色
   :header-rows: 1
   :widths: 22 40 38

   * - 角色
     - 请求的主包
     - 能力
   * - ``client``
     - ``takler``
     - 纯 Python 接收，默认 gRPC
   * - ``tui``、``http-client``
     - ``takler[tui]`` 或 ``takler[http]``
     - 纯客户端，分别增加终端或 HTTP 依赖
   * - ``native``、``tui-native``
     - ``takler[native]`` 或 ``takler[tui,native]``
     - 统一原生库，可选终端
   * - ``server``、``server-http``
     - ``takler[server]`` 或 ``takler[server,http]``
     - 同一份原生库，后者带 HTTP 依赖
   * - ``all``
     - ``takler[server,native,tui,http,log]``
     - 同时安装终端、HTTP 和 Loguru
   * - ``s5-service``、``s5``
     - 旧版 ``takler[server,http]``
     - 均带 Core 0.1.5，后者另装旧独立 Summary 0.1.0

HTTP 监听须单独配置。安装选项不授予访问、启动或提交权限。
Go 客户端单独部署。连接和日志设置见 :doc:`connect-config` 与 :doc:`logging`。

在空环境中离线安装
------------------

以下步骤针对本机复验过的 S6 离线介质，平台为 Linux x86-64 glibc，
常规 GIL 的 CPython 3.11 至 3.14。每个次版本有独立的原生 wheel。
使用已安装的解释器、Bash 和 uv。目标机安装 wheel 无需 Rust 工具链。
从源码构建其他版本见 :doc:`/tutorial/hpc-appendix`。

先取得经独立核实的 Takler 源码、``scripts/check_offline_release.py`` 和
``native/tests/s6-release.json``。离线介质里的服务源码对应构建提交
``3533aa881dc8``，校验器和安装示例来自后续提交。不要从待检目录生成
可信摘要。以下命令从包含本手册的可信仓库根目录执行。设置 ``MEDIA`` 为
包含 ``SHA256SUMS``、``linux-x86_64/``、``third-party/`` 和 ``rollback/``
的绝对路径。在干净的 Bash 会话中运行，清除额外的软件源、安装覆盖项和
测试用的 Takler 配置。示例使用同一会话和私有临时目录。

.. code-block:: bash

    set -euo pipefail
    umask 077
    : "${MEDIA:?Set MEDIA to the verified release directory}"
    PY=$(uv python find --offline --system 3.14)
    WORK=$(mktemp -d)
    install_example=doc/examples/installation/install_offline.sh
    "$PY" -IB scripts/check_offline_release.py "$MEDIA"
    bash "$install_example" "$MEDIA" "$PY" "$WORK/client" client
    bash "$install_example" "$MEDIA" "$PY" "$WORK/native" native
    bash "$install_example" "$MEDIA" "$PY" "$WORK/server" server-http

:download:`安装示例 <../../examples/installation/install_offline.sh>` 先核对
220 个文件和总索引。随后仅从选定的 wheel 目录与相应的第三方目录安装，
使用运行依赖约束和临时缓存。最后检查依赖、实际导入路径、安装文件内容和
原生接口。使用全新目标路径。目录已存在、安装失败或校验失败时停止，
保留输出并查清原因。正式部署应为每个所需角色选择新的持久位置。

纯客户端应只列出 ``takler``。原生客户端和服务器都应列出
``takler 0.1.1.dev534+g3533aa881`` 和 ``takler_core_native 0.1.6``。
复查现有环境时使用该环境自己的 Python。``--installed native`` 核对两包组合，
HTTP、TUI 等附加能力还要用对应入口或传输实际试用。

.. code-block:: bash

    "$WORK/client/bin/python" -IB scripts/check_offline_release.py "$MEDIA" --installed client
    "$WORK/native/bin/python" -IB scripts/check_offline_release.py "$MEDIA" --installed native
    "$WORK/server/bin/python" -IB scripts/check_offline_release.py "$MEDIA" --installed native

验证读取、拒绝和恢复
--------------------

以下演练使用私有目录、回环接口和系统分配的端口。先取消旧的后端选择。
每次用新的检查点路径，不要传入业务文件。脚本中的拒绝属于预期检查，
只有命令整体退出 0 且末尾结果相符才算完成。

.. code-block:: bash

    unset TAKLER_CORE_BACKEND
    client="$WORK/client/bin/python"
    native="$WORK/native/bin/python"
    server="$WORK/server/bin/python"
    "$client" -IB scripts/check_installed.py client "$WORK/client.check"
    "$native" -IB scripts/check_installed.py native "$WORK/native.check"
    "$server" -IB scripts/check_installed.py http "$WORK/server.check"
    "$server" -IB scripts/check_wheel_query.py serve client "$client" "$WORK/pure.peer"
    "$server" -IB scripts/check_wheel_query.py serve native "$native" "$WORK/native.peer"

* 纯客户端能定义和预检 Flow。尝试在本机创建服务时打印 ``WHEEL_REJECT``，
  提示缺少 Core，不写检查点。``takler-server --help`` 可用也不能证明能启动服务。
* 原生组先在测试进程内模拟错误的服务接口，确认拒绝后恢复正确接口，
  再启停服务并验证恢复保护。最终 ``WHEEL_SERVICE`` 应显示
  ``takler_core_native.LiveCore``、服务 API 10、摘要 API 1、实际库摘要和
  ``recovery`` 字段的 ``verified``。其中 ``http`` 是检查脚本对带 HTTP 依赖服务的名称。
* 两次 ``WHEEL_QUERY`` 都从独立的服务进程读取 ``/``、``/wheel`` 和
  ``/wheel/job``。``usage.source`` 应分别为 ``python`` 和 ``combined``。
  原生读取应有一页原生解码、零回退。两个客户端示例均走 gRPC。
  另装 ``http-client`` 后，用同名检查参数可以同时验证 gRPC 和 HTTP。

升级与退回
----------

#. 保存原服务、解释器、扩展、依赖、日志后端、配置和执行器。分别核查
   源与目标环境。仅换客户端时，用原服务试读同一范围，按
   :doc:`monitor-upgrade` 关闭旧会话并建立新基线。
#. 旧环境有独立 Summary 且没有 Core 时，新主包仍可使用兼容的旧接收器。
   发现 Core 后只检查 Core 的接收能力。旧 Core 即使能提供服务 API 10，
   也可能缺少摘要接口。统一库缺少接收能力或导入失败时，客户端退回严格
   Python 路径。不得用残留的独立包补齐交付检查。
#. 客户端出现问题时先在独立的纯客户端环境复现。服务切换要按
   :doc:`handoff` 核实停机保存、在途身份、外部收据、取消与占用。
   不要在运行中的服务环境删除或替换 Core。退回时整套切换，重新检查交接条件。

以下命令在另一目录准备旧版三包组合。复现仅带 Core 的旧服务时将角色改为
``s5-service``，同时更换目标目录和核查参数。安装旧环境不会移交提交权。

.. code-block:: bash

    bash "$install_example" "$MEDIA" "$PY" "$WORK/rollback" s5
    "$WORK/rollback/bin/python" -IB scripts/check_offline_release.py "$MEDIA" --installed s5

原服务与目标均使用 API 10 时也要核对两份清单，见 :doc:`reconciliation`。
出现错 ABI、来源不符、库未加载或保护未解除时见 :doc:`troubleshooting`。
本机受测组合及限制见 :doc:`support-boundaries`。

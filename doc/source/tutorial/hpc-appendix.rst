附录：HPC 环境
==================

本附录收录教程正文中省略的 HPC 特定内容，正文的 :doc:`getting-started/index`
已经改为面向普通 Linux 服务器，不依赖本附录中的任何内容即可完整走完教程。

使用预安装环境（以 CMA-HPC2023-SC3 为例）
--------------------------------------------

在中国气象局国家级气象超算子系统 3 (CMA-HPC2023-SC3) 上，如果有人已经用 ``module`` 方式发布了 takler 环境，可以直接加载，跳过手动安装 Python 包的步骤：

.. code-block:: bash

    export MODULEPATH=/g1/u/wangdp/modules:$MODULEPATH
    module load wangdp/share/tool/takler/latest

上述路径与模块名只是一个示例，实际的 ``MODULEPATH`` 与模块名取决于超算上负责发布该环境的账户，请向管理该环境的团队确认。

离线安装
------------

已有固定的 S6 离线介质时，按 :doc:`/operation/packages` 核验和安装。
以下步骤适用于从源码另行准备本地构建。新构建须建立自己的可信记录。

在与目标机的 CPython 版本、架构和系统库匹配的联网构建机上，从同一提交准备
主包、Core 和第三方依赖。下例需要 uv、Rust 和带 pip 的目标 Python。
在仓库根目录执行，输出目录要全新，并按平台和 Python 版本分开存放。

.. code-block:: bash

    set -euo pipefail
    out=../linux-x86_64/3.12
    mkdir -p "$out"
    python scripts/build_wheels.py "$out/pair"
    cp scripts/build_wheels.py "$out/"
    uv export --locked --no-default-groups --extra http --extra tui --extra log \
        --no-emit-project -o "$out/runtime.txt" >/dev/null
    python -m pip download --require-hashes --only-binary=:all: \
        -r "$out/runtime.txt" -d "$out/deps"
    (cd "$out" && sha256sum build_wheels.py runtime.txt pair/*whl pair/manifest.json \
        pair/SHA256SUMS deps/*.whl > SHA256SUMS)

通过可信渠道核对顶层清单的摘要。将整个版本目录复制到目标机，在该目录下
激活干净虚拟环境，先核验清单及本机 ABI，再安装。不要混放其他 wheel。

.. code-block:: bash

    set -euo pipefail
    sha256sum -c SHA256SUMS
    python -IB build_wheels.py pair --verify
    python -m pip install --no-index --only-binary=:all: --find-links pair \
        --find-links deps 'takler[server,http]'
    python -m pip check
    takler-server --help

只读客户端可选择 ``takler`` 或 ``takler[tui]``。需要原生摘要时选
``takler[native]``。它与 ``takler[server]`` 使用同一份 Core。
纯客户端构建与核验都可加 ``--client-only``。旧版的独立 Summary
不属于新交付目录。

从 Linux x86-64 源码仓库一次准备四个版本时，先预热 uv 与 Cargo 缓存，
在干净提交上执行 ``bash native/tools/release/build.sh ../linux-x86_64``。
``main/`` 保存主包和源码包，源码包不包含可直接安装的原生库。
各版本子目录复用同一主包。用下列命令核对同一提交的锁文件与配套索引。

.. code-block:: bash

    python scripts/release_bundle.py ../linux-x86_64 --commit "$(git rev-parse HEAD)" --verify

发布工作流另行检查标签、对应提交的 CI 和主包清单，并为各 ABI 构建原生包。
下载 CI 配套制品后，上述核验命令还应加 ``--tagged``。
PyPI 上传步骤仅处理主 wheel 和源码包，目标机还需取得匹配的原生制品与第三方依赖。

若脚本使用 Go 客户端，另行准备相应平台的 ``takler_client``。
上述步骤是离线安装方法，实际集群作业仍需在目标环境验证。

作业调度系统集成
--------------------

takler 负责依赖调度、job 脚本生成及 child 状态回报。
``ShellRunner.spawn()`` 在服务节点执行一次提交命令。默认直接执行 job 文件。
部署在 Slurm 环境时，可在 Flow 上配置 ``sbatch``，例如

.. code-block:: python

   flow.add_parameter("TAKLER_SHELL_JOB_CMD", "sbatch {{ TAKLER_JOB | shquote }}")

使用 orvix 的站点可以把同一个参数设为下面的命令。每次尝试只选一种命令。

.. code-block:: python

   flow.add_parameter(
       "TAKLER_SHELL_JOB_CMD",
       "orvix submit --scheduler slurm {{ TAKLER_JOB | shquote }}",
   )

将选用的命令安装在服务账户的 PATH 中。按站点要求配置脚本的解释器、
队列、账户和资源指令。计算节点需能访问脚本及客户端，
并能向 takler 回报 init/complete/abort。提交命令退出成功不等于计算作业完成。
本教程不连接真实 HPC 队列进行验收。

若需记录 ``{{ TAKLER_JOB }}.info.yaml`` 供人工核查，可在上述任一命令的
定义中加上 ``flow.add_parameter("TAKLER_JOB_INFO_SUFFIX", ".info.yaml")``。
该设置只记录预期路径。提交命令若返回失败，先核实外部是否已接收，
再决定是否重新执行。

takler CLI/TUI 当前没有 kill 命令。终止队列作业应使用 orvix 或调度系统工具，
随后核对任务状态；不要将调度器作业 ID 一律当作本地进程号。

.. note::

    与 ecFlow 相比的完整能力差异清单（含作业提交方式）集中在用户指南的
    :doc:`/guide/ecflow-differences` 一页。

开始使用
==========

开始教程前需要配置 takler 使用环境。本节以一台普通 Linux 服务器为例，
不依赖任何特定 HPC 系统或账户。如果你需要在 HPC 环境（如通过 ``module`` 加载预安装环境、
离线安装）中使用 takler，请参考 :doc:`/tutorial/hpc-appendix`。

安装 takler 环境
-----------------

本教程使用 takler 项目的两个软件包：

* `takler <https://github.com/cemc-oper/takler>`_ 提供 Python API 和同进程 Rust 调度核心，用于创建工作流并运行 takler 服务
* `takler-client <https://github.com/cemc-oper/takler-client>`_：takler 命令行客户端 (Golang)，用于与 takler 服务进行交互

本教程的客户端命令同时给出两种写法：Go 客户端 ``takler_client`` 与 Python 客户端
``takler-client-py`` （随 takler 包一起安装，见下文），两者二选一即可。

安装 takler 软件包
^^^^^^^^^^^^^^^^^^^^^^

安装 `Python 环境 <https://www.python.org/downloads/>`_ (要求 3.11 及以上版本)，
准备 uv 和支持 Rust 2024 edition 的工具链。从开发版源码安装时，uv 会创建独立的虚拟环境。

.. code-block:: bash

    git clone https://github.com/cemc-oper/takler
    cd takler
    uv sync --locked --no-default-groups --extra server
    source .venv/bin/activate

安装完成后即可使用 Python 客户端 ``takler-client-py``。
Python 创建 ``TaklerServer`` 时会在进程内创建调度核心。预先添加 Flow 与
先启动空服务再由客户端加载使用同一个 API。无需配置后端或管理额外的 Rust 进程。

现在可以直接在仓库根目录运行 :doc:`first-workflow`。它使用随包安装的 Python
客户端运行本机作业、查询结果并重启服务。后续分步教程会把它用到的
脚本、参数、服务和客户端操作逐个展开。

安装 takler 客户端（可选，Go 版本）
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

如果希望使用 Go 版本的客户端 ``takler_client``，需要安装
`Golang 环境 <https://go.dev/doc/install>`_，下载最新代码并编译：

.. code-block:: bash

    git clone https://github.com/cemc-oper/takler-client
    cd takler-client
    make

编译后会在 **bin** 目录生成可执行程序 ``takler_client``。
将其拷贝到环境变量 ``PATH`` 可以访问到的目录中（例如 ``$HOME/bin``），或将其目录加入到 ``PATH`` 中。

创建教程目录
----------------

为教程创建单独的目录：

.. code-block:: bash

    export TAKLER_HOME=$HOME/takler-tutorial
    mkdir -p ${TAKLER_HOME}
    cd ${TAKLER_HOME}

后续各节均假定当前目录为 ``${TAKLER_HOME}``，且该环境变量在当前 shell 会话中保持设置。


.. toctree::
   :hidden:
   :maxdepth: 2

   first-workflow
   define-a-new-flow
   understanding-includes
   define-the-first-task
   checking-job-creation
   checking-the-job
   starting-a-server
   understanding-the-client
   starting-the-flow
   checking-the-results

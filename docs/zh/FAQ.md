# FAQ<a name="ZH-CN_TOPIC_0000002533293127"></a>

## 故障处理流程<a name="ZH-CN_TOPIC_0000002501533080"></a>

Hyper MPI提交任务出现异常或者报错时，可通过“回退法”来定位故障原因，并通过以下步骤进行故障处理。

**操作步骤<a name="title3090mcpsimp"></a>**

1. 切换成默认算法（不指定算法编号）。
    - 如无故障，说明指定算法不支持当前场景，可联系华为技术支持获取帮助。
    - 如仍有故障，执行[步骤2](#d1e6521)。

2. <a name="d1e6521"></a>屏蔽coll-ucg模块。

    在mpirun命令中增加--mca coll ^ucg参数进行提交。如无故障，说明Open MPI支持此场景但Hyper MPI不支持。

    如仍有故障，可能性有两个：

    - Open MPI本身不支持该场景。
    - MPI使用方法不当。可从环境变量设置、MPI安装等多方面进行排查，具体故障可参考故障处理其他章节。

## 作业进程数过大，报错：There are not enough slots available...<a name="ZH-CN_TOPIC_0000002533333081"></a>

**现象描述<a name="title3559mcpsimp"></a>**

提交MPI作业的进程数大于集群作业执行节点CPU总核数，导致mpirun命令运行失败。

运行失败示例如下：

```bash
mpirun -np 1025 --hostfile hf8 hmpifile_2021/allreduce/AllReduce
```

```
--------------------------------------------------------------------------
There are not enough slots available in the system to satisfy the 1025
slots that were requested by the application:

  hmpifile_2021/allreduce/AllReduce

Either request fewer slots for your application, or make more slots
available for use.

A "slot" is the Open MPI term for an allocatable unit where we can
launch a process.  The number of slots available are defined by the
environment in which Open MPI processes are run:

  1. Hostfile, via "slots=N" clauses (N defaults to number of
     processor cores if not provided)
  2. The --host command line parameter, via a ":N" suffix on the
     hostname (N defaults to 1 if not provided)
  3. Resource manager (e.g., SLURM, PBS/Torque, LSF, etc.)
  4. If none of a hostfile, the --host command line parameter, or an
     RM is present, Open MPI defaults to the number of processor cores

In all the above cases, if you want Open MPI to default to the number
of hardware threads instead of the number of processor cores, use the
--use-hwthread-cpus option.

Alternatively, you can use the --oversubscribe option to ignore the
number of available slots when deciding the number of processes to
launch.
--------------------------------------------------------------------------
```

>![](public_sys-resources/icon-note.gif) **说明：**
>1025：表示提交MPI作业的进程数。

**可能原因<a name="title3571mcpsimp"></a>**

运行mpirun命令时的进程数大于集群作业执行节点CPU总核数。

**恢复步骤<a name="title3575mcpsimp"></a>**

1. 使用PuTTY工具，以Hyper MPI普通用户（例如“hmpi_user”）登录至作业执行节点。
2. 执行以下命令，查询每个作业执行节点的CPU核数。

    ```bash
    lscpu
    ```

    ```
    Architecture:          aarch64
    Byte Order:            Little Endian
    CPU(s):                128
    On-line CPU(s) list:   0-127
    Thread(s) per core:    1
    Core(s) per socket:    64
    Socket(s):             2
    NUMA node(s):          4
    Model:                 0
    CPU max MHz:           2600.0000
    CPU min MHz:           200.0000
    BogoMIPS:              200.00
    L1d cache:             64K
    L1i cache:             64K
    L2 cache:              512K
    L3 cache:              65536K
    NUMA node0 CPU(s):     0-31
    NUMA node1 CPU(s):     32-63
    NUMA node2 CPU(s):     64-95
    NUMA node3 CPU(s):     96-127
    Flags:                 fp asimd evtstrm aes pmull sha1 sha2 crc32 atomics fphp asimdhp cpuid asimdrdm jscvt fcma dcpop
    ```

3. 计算集群作业执行节点CPU总核数，确保在运行mpirun命令时的进程数小于等于集群作业执行节点CPU总核数。以八个节点总核数1024为例，执行以下命令可成功提交MPI作业。

    ```bash
    mpirun -np 1024 --hostfile hf8 hmpifile_2021/allreduce/AllReduce
    ```

    ```
    All tests are success
    ```

## 多节点运行mpirun时异常<a name="ZH-CN_TOPIC_0000002501533082"></a>

**现象描述<a name="title1621mcpsimp"></a>**

- 多节点运行mpirun命令时，无任何反应。运行top命令时，无mpirun进程。
- 多节点运行mpirun命令时，出现如下报错信息：

    ```
    [1632387881.405868] [arm-node88:57923:0]       mm_posix.c:194  UCX  ERROR shm_open(file_name=/ucx_shm_posix_23f3f65f flags=0xc2) failed: Permission denied
    [1632387881.405910] [arm-node88:57923:0]        uct_mem.c:132  UCX  ERROR failed to allocate 8447 bytes using md posix for mm_recv_fifo: Shared memory error
    [1632387881.405917] [arm-node88:57923:0]       mm_iface.c:605  UCX  ERROR mm_iface failed to allocate receive FIFO
    [arm-node88:57923] coll_ucx_component.c:360  Warning: Failed to create UCG worker, automatically select other available and highest priority collective component.
    [1632387881.411347] [arm-node88:57923:0]       mm_posix.c:194  UCX  ERROR shm_open(file_name=/ucx_shm_posix_6ae5143e flags=0xc2) failed: Permission denied
    [1632387881.411359] [arm-node88:57923:0]        uct_mem.c:132  UCX  ERROR failed to allocate 8447 bytes using md posix for mm_recv_fifo: Shared memory error
    [1632387881.411366] [arm-node88:57923:0]       mm_iface.c:605  UCX ERROR mm_iface failed to allocate receive FIFO
    [arm-node88:57923] pml_ucx.c:274  Error: Failed to create UCP worker
    [arm-node88:57923] *** An error occurred in MPI_Allreduce
    [arm-node88:57923] *** reported by process [878510081,70368744177671]
    [arm-node88:57923] *** on communicator MPI_COMM_WORLD
    [arm-node88:57923] *** MPI_ERR_INTERN: internal error
    [arm-node88:57923] *** MPI_ERRORS_ARE_FATAL (processes in this communicator will now abort,
    [arm-node88:57923] *** and potentially your MPI job)
    ```

**可能原因<a name="title1653mcpsimp"></a>**

多节点运行mpirun命令时，存在节点与节点间不能互相通信。

**恢复步骤<a name="title1657mcpsimp"></a>**

1. 使用PuTTY工具，以Hyper MPI普通用户（例如“hmpi_user”）登录至作业执行节点。
2. 检查所有节点是否都安装Hyper MPI且各节点安装路径是否一致，或者检查Hyper MPI是否安装在已挂载的共享目录上。
3. 检查环境变量是否配置正确。详情请参见《Kunpeng HPCKit 26.2.0 安装指南》中“安装卸载HPCKit > 设置环境变量”。

## 多节点运行mpirun时报某个文件无法找到或打开<a name="ZH-CN_TOPIC_0000002501373230"></a>

**现象描述<a name="title4779mcpsimp"></a>**

- 多节点运行mpirun命令时，报某个.so文件无法找到或打开。

    ```bash
    mpirun --allow-run-as-root -np 4 -N 2 --hostfile /hf2 /AllReduce
    ```

    ```
    mpirun: error while loading shared libraries: libopen-rte.so.40: cannot open shared object file: No such file or directory
    ```

- 多节点运行mpirun命令时，报某个文件无法找到或打开。

    ```bash
    mpirun --allow-run-as-root -np 4 -N 2 --hostfile /hf2 /AllReduce
    ```

    ```
    bash: /Hyper-MPI_x.x.x_aarch64_CentOS7.6_GCCx.x.x_MLNX-OFED5.0/ompi/bin/orted: No such file or directory
    ```

**可能原因<a name="title4796mcpsimp"></a>**

- 报某个.so文件无法找到或打开。

    “.bashrc”文件未配置“LD_LIBRARY_PATH”环境变量。

- 报某个文件无法找到或打开。

    两个节点Hyper MPI安装路径不同。

**恢复步骤<a name="title4803mcpsimp"></a>**

- 报某个.so文件无法找到或打开。
    1. 使用PuTTY工具，以Hyper MPI普通用户（例如“hmpi_user”）登录至作业执行节点。
    2. 检查环境变量是否配置正确，详情请参见《Kunpeng HPCKit 26.2.0 安装指南》中“安装卸载HPCKit > 设置环境变量”。

- 报某个文件无法找到或打开。
    1. 使用PuTTY工具，以Hyper MPI普通用户（例如“hmpi_user”）登录至作业执行节点。
    2. 检查所有节点是否都安装Hyper MPI且各节点安装路径是否一致，或者检查Hyper MPI是否安装在已挂载的共享目录上。

## 运行MPI作业提示网络设备内存无法分配<a name="ZH-CN_TOPIC_0000002533333083"></a>

**现象描述<a name="title1669mcpsimp"></a>**

运行MPI作业时，提示网络设备内存无法分配：

```
ERROR ibv_open_device(mlx5_0) failed: Cannot allocate memory
```

**可能原因<a name="title1673mcpsimp"></a>**

MPI作业执行节点内存不足，导致提示网络设备内存无法分配。

**恢复步骤<a name="title1676mcpsimp"></a>**

1. 使用PuTTY工具，以Hyper MPI普通用户（例如“hmpi_user”）登录至作业执行节点。
2. 执行以下命令，查看作业执行节点上正在运行的进程。

    ```bash
    top
    ```

3. 关闭与MPI作业执行无关的进程。

## 指定网卡名称错误，报错：network device '***' is not available<a name="ZH-CN_TOPIC_0000002533293131"></a>

**现象描述<a name="title2034mcpsimp"></a>**

提交MPI作业时指定的网卡名称错误导致mpirun命令运行失败。

运行失败示例如下：

```bash
mpirun -np 8 -N 1 --hostfile ~/hmpifile_2021/hostfile/hf8 -x UCX_NET_DEVICES=mlx5_0:2 ~/hmpifile_2021/allreduce/AllReduce
```

```
[1632383945.549496] [arm-node132:2635376:0] ucp_context.c:732 UCX WARN network device 'mlx5_0:2' is not available, please use one or more of: 'enp189s0f0'(tcp), 'enp1s0'(tcp), 'mlx5_0:1'(ib)
```

**可能原因<a name="title2043mcpsimp"></a>**

运行mpirun命令时指定的网卡资源名称有误。

**恢复步骤<a name="title2047mcpsimp"></a>**

1. 使用PuTTY工具，以Hyper MPI普通用户（例如“hmpi_user”）登录至作业执行节点。
2. <a name="d1e7211"></a>执行以下命令，查询当前作业执行节点所有可用的网卡名称。

    ```bash
    ibdev2netdev
    ```

    ```
    mlx5_0 port 1 ==> enp1s0 (Up)
    ```

3. 执行以下命令，将网卡名称修改为当前可用网卡名称，如mlx5_0:1。

    ```bash
    mpirun -np 16 -N 2 --hostfile ~/hmpifile_2021/hostfile/hf8 -x UCX_NET_DEVICES=mlx5_0:1 ~/hmpifile_2021/allreduce/AllReduce
    ```

    >![](public_sys-resources/icon-note.gif) **说明：**
    >- ~/hmpifile_2021/hostfile：表示指定作业运行节点的文件路径。
    >- hf8：表示指定作业运行节点的文件。
    >- ~/hmpifile_2021/allreduce：表示指定运行作业的路径。
    >- AllReduce：表示指定的运行作业。
    >- mlx5_0:1：表示[步骤2](#d1e7211)查询到的网卡名称。

## 指定网络类型错误，提示指定的网络类型不可用<a name="ZH-CN_TOPIC_0000002501533084"></a>

**现象描述<a name="title4576mcpsimp"></a>**

- 提交MPI作业时指定的网络类型错误导致mpirun命令运行失败。

    运行失败示例如下：

    ```bash
    mpirun -np 16 -N 2 --hostfile ~/hmpifile_2021/hostfile/hf8 -x UCX_NET_DEVICES=mlx5_0:1 -x UCX_TLS=tcp ~/hmpifile_2021/allreduce/AllReduce
    ```

    ```
    [1632384264.377328] [arm-node132:2637768:0] ucp_context.c:1073 UCX ERROR no usable transports/devices (asked tcp on network:mlx5_0:1 )
    [arm-node132:2637768] *** An error occurred in MPI_Allreduce
    [arm-node132:2637768] *** reported by process [2539913217,0]
    [arm-node132:2637768] *** on communicator MPI_COMM_WORLD
    [arm-node132:2637768] *** MPI_ERR_INTERN: internal error
    [arm-node132:2637768] *** MPI_ERRORS_ARE_FATAL (processes in this communicator will now abort,
    [arm-node132:2637768] *** and potentially your MPI job)
    [arm-node132:2637714] 7 more processes have sent help message help-mpi-errors.txt / mpi_errors_are_fatal
    [arm-node132:2637714] Set MCA parameter "orte_base_help_aggregate" to 0 to see all help / error messages
    ```

- 提交MPI作业时传输模式不支持，报如下错误：

    ```
    UCX WARN transport 'rc_x' is not available, please use one or more of: cma, ib, mm, posix, rc, rc_v, rc_verbs, self, shm, sm, sysv, tcp, ud, ud_v, ud_verbs
    ```

**可能原因<a name="title4596mcpsimp"></a>**

运行mpirun命令时指定了无效的-x UCX_TLS参数，不同网络设备所支持的传输模式不同。

**恢复步骤<a name="title4600mcpsimp"></a>**

1. 使用PuTTY工具，以Hyper MPI普通用户（例如“hmpi_user”）登录至作业执行节点。
2. <a name="d1e7346"></a>执行以下命令，查询当前作业执行节点所有可用的网卡类型以及相应的网络协议。

    ```bash
    ucx_info -d
    ```

    ```
    Transport: rc_mlx5
    Device: mlx5_0:1
    ```

3. 执行以下命令，将网络协议修改为当前可用网络协议。

    ```bash
    mpirun -np 16 -N 2 --hostfile ~/hmpifile_2021/hostfile/hf8 -x UCX_NET_DEVICES=mlx5_0:1 -x UCX_TLS=rc_mlx5 ~/hmpifile_2021/allreduce/AllReduce
    ```

    >![](public_sys-resources/icon-note.gif) **说明：**
    >- ~/hmpifile_2021/hostfile：表示指定作业运行节点的文件路径。
    >- hf8：表示指定作业运行节点的文件。
    >- ~/hmpifile_2021/allreduce：表示指定运行作业的路径。
    >- AllReduce：表示指定的运行作业。
    >- mlx5_0:1：表示[步骤2](#d1e7346)查询到的网卡类型。
    >- rc_mlx5：表示[步骤2](#d1e7346)查询到的网络协议。

## 指定主机名错误，报错：Name or service not known<a name="ZH-CN_TOPIC_0000002501373232"></a>

**现象描述<a name="title2122mcpsimp"></a>**

提交MPI作业时指定hostfile中的主机名错误导致mpirun命令运行失败。

运行失败示例如下：

```bash
mpirun -np 16 -N 2 --hostfile ~/hmpifile_2021/hostfile/hf8 -x UCX_NET_DEVICES=mlx5_0:1 /home/hmpi_user/hmpifile_2021/allreduce/AllReduce
```

```
ssh: Could not resolve hostname arm-node056: Name or service not known
--------------------------------------------------------------------------
ORTE was unable to reliably start one or more daemons.
This usually is caused by:

* not finding the required libraries and/or binaries on
  one or more nodes. Please check your PATH and LD_LIBRARY_PATH
  settings, or configure OMPI with --enable-orterun-prefix-by-default

* lack of authority to execute on one or more specified nodes.
  Please verify your allocation and authorities.

* the inability to write startup files into /tmp (--tmpdir/orte_tmpdir_base).
  Please check with your sys admin to determine the correct location to use.

* compilation of the orted with dynamic libraries when static are required
  (e.g., on Cray). Please check your configure cmd line and consider using
  one of the contrib/platform definitions for your system type.

* an inability to create a connection back to mpirun due to a
  lack of common network interfaces and/or no route found between
  them. Please check network connectivity (including firewalls
  and network routing requirements).
--------------------------------------------------------------------------
--------------------------------------------------------------------------
ORTE does not know how to route a message to the specified daemon
located on the indicated node:

  my node: arm-node056
  target node: arm-node011

This is usually an internal programming error that should be
reported to the developers. In the meantime, a workaround may
be to set the MCA param routed=direct on the command line or
in your environment. We apologize for the problem.
--------------------------------------------------------------------------
[arm-node132:2640389] 5 more processes have sent help message help-errmgr-base.txt / no-path
[arm-node132:2640389] Set MCA parameter "orte_base_help_aggregate" to 0 to see all help / error messages
```

**可能原因<a name="title2131mcpsimp"></a>**

运行mpirun命令时hf8文件中指定的主机名在局域网中不存在。

**恢复步骤<a name="title2135mcpsimp"></a>**

1. 使用PuTTY工具，以Hyper MPI普通用户（例如“hmpi_user”）登录至作业执行节点。
2. 执行以下命令，修改“hf8”文件。

    1. 打开“hf8”文件。

        ```bash
        vi ~/hmpifile_2021/hostfile/hf8
        ```

    >![](public_sys-resources/icon-note.gif) **说明：**
    >- ~/hmpifile_2021/hostfile：表示指定作业运行节点的文件路径。
    >- hf8：表示指定作业运行节点的文件。

    2. 按“i”进入编辑模式，根据错误提示将“arm-node056”改成“arm-node134”（局域网中存在此主机名）。

        ```
        arm-node134
        ```

    3. 按“Esc”键，输入:wq!，按“Enter”保存并退出编辑。

3. 执行以下命令，验证“hf8”文件是否修改成功。

    ```bash
    mpirun -np 16 -N 2 --hostfile ~/hmpifile_2021/hostfile/hf8 -x UCX_NET_DEVICES=mlx5_0:1 ~/hmpifile_2021/allreduce/AllReduce
    ```

    >![](public_sys-resources/icon-note.gif) **说明：**
    >- ~/hmpifile_2021/allreduce：表示指定运行作业的路径。
    >- AllReduce：表示指定的运行作业。

    出现以下回显信息，表示“hf8”文件修改成功。

    ```
    All tests are success
    ```

## 通信过程建链报错：ucp_ep_create(...)failed: Destination is unreachable<a name="ZH-CN_TOPIC_0000002533333085"></a>

**现象描述<a name="title4517mcpsimp"></a>**

MPI进程在通信建链中返回如下错误信息：

```
ucp_ep_create(peer proc=0 peer hostname=6426-node125) failed: Destination is unreachable
```

**可能原因<a name="title4521mcpsimp"></a>**

ep在与对端建链时，由于网络问题导致建链请求无法到达对端。

**恢复步骤<a name="title4524mcpsimp"></a>**

- 查看除ucp_ep_create报错之外的报错日志，根据错误日志中的信息在本章中检索有无对应的具体章节。
- 若本章中能够检索到报错信息，进入具体章节按照说明进行故障排查。
- 若本章中检索不到报错信息，ucp_ep_create报错中会打印对端节点名，在两端节点上检查网络配置、网卡配置是否有问题。

## 在-x UCX_IB_GID_INDEX命令中指定GID后报错<a name="ZH-CN_TOPIC_0000002533293133"></a>

**现象描述<a name="title3623mcpsimp"></a>**

在-x UCX_IB_GID_INDEX命令中指定无效GID后，出现如下报错：

```
ib_device.c:848 UCX ERROR ibv_query_gid(dev=mlx5_0 port=1 index=10) failed: No such file or directory
```

在-x UCX_IB_GID_INDEX命令中指定GID后，出现如下报错：

```
pml_ucx.c:384 Error: ucp_ep_create(proc=1) failed: Destination is unreachable
```

**可能原因<a name="title3629mcpsimp"></a>**

- 命令行指定的GID与服务器GID不一致。
- 多台作业执行节点GID不一致。

**恢复步骤<a name="title3634mcpsimp"></a>**

- 命令行指定的GID与服务器GID不一致。
    1. 使用PuTTY工具，以Hyper MPI普通用户（例如“hmpi_user”）登录至作业执行节点。
    2. <a name="d1e7678"></a>执行以下命令，查询GID的值。

        ```bash
        show_gids | grep -E "((25[0-5]|2[0-4][0-9]|1[0-9][0-9]|[1-9]?[0-9])\\.){3}(25[0-5]|2[0-4][0-9]|1[0-9][0-9]|[1-9]?[0-9])" | grep v2 | awk '{print $3}'
        ```

        查询结果如下：

        ```
        5
        ```

        > ![](public_sys-resources/icon-note.gif) **说明：**
        > 
        > 5：表示查询到的GID值。

    3. 执行以下命令，指定GID值为[步骤2](#d1e7678)中查询到的GID的值，例如5。

        ```bash
        mpirun -np <进程数> --hostfile <hostfile路径> -x UCX_IB_GID_INDEX=5 <运行作业路径>
        ```

- 多台作业执行节点GID不一致。
    1. 使用PuTTY工具，以Hyper MPI普通用户（例如“hmpi_user”）登录至作业执行节点。
    2. 执行以下命令，修改“~/.bashrc”文件。

        打开“~/.bashrc”文件。

        ```bash
        vi ~/.bashrc
        ```

        按“i”进入编辑模式，添加如下内容。

        ```
        v2_gid=$(show_gids | grep -E "((25[0-5]|2[0-4][0-9]|1[0-9][0-9]|[1-9]?[0-9])\.){3}(25[0-5]|2[0-4][0-9]|1[0-9][0-9]|[1-9]?[0-9])" | grep v2 | awk '{print $3}')
        export UCX_IB_GID_INDEX=$v2_gid
        ```

        按“Esc”键，输入:wq!，按“Enter”保存并退出编辑。

    3. 执行以下命令，使配置生效。

        ```bash
        source ~/.bashrc
        ```

## 找不到ARP表项引起的超时报错：ibv_create_ah...failed: Connection timed out<a name="ZH-CN_TOPIC_0000002501533086"></a>

**现象描述<a name="title6580mcpsimp"></a>**

用户在提交大规模MPI作业时高概率报错建链超时，作业输出日志报错有“Connection timed out”：

```
[agent363:373418:0:373418] ud iface.c:49 Fatal: iface 0x1ddfcb30: failed to get peer address
=== backtrace (tid: 373418) ====
0 /share/software/mpi/hmpi/1.2.1/bisheng2.5.0/hucx/lib/libucs.so.0(ucs_fatal_error_message+0x38) [0x40012c420128]
1 /share/software/mpi/hmpi/1.2.1/bisheng2.5.0/hucx/lib/libucs.so.0(+0x2025c) [0x40012c42025c]
2 /share/software/mpi/hmpi/1.2.1/bisheng2.5.0/hucx/lib/ucx/libuct_ib.so.0(uct_ud_iface_cep_insert_ep+0) [0x40012c5157e0]
3 /share/software/mpi/hmpi/1.2.1/bisheng2.5.0/hucx/lib/ucx/libuct_ib.so.0(uct_ud_ep_create_connected_common+0xd4) [0x40012c5184c4]
4 /share/software/mpi/hmpi/1.2.1/bisheng2.5.0/hucx/lib/libucp.so.0(ucp_wireup_ep_connect_aux+0xc0) [0x400127f51be0]
5 /share/software/mpi/hmpi/1.2.1/bisheng2.5.0/hucx/lib/libucp.so.0(ucp_wireup_ep_connect+0xe4)[0x400127f522e4]
6 /share/software/mpi/hmpi/1.2.1/bisheng2.5.0/hucx/lib/libucp.so.0(ucp_wireup_init_lanes+0x8d4)[0x400127f53e94]
7 /share/software/mpi/hmpi/1.2.1/bisheng2.5.0/hucx/lib/libucp.so.0(ucp_ep_create_to_worker_addr+0x78) [0x400127f1cf58]
8 /share/software/mpi/hmpi/1.2.1/bisheng2.5.0/hucx/lib/libucp.so.0(ucp_ep_create+0x4b0) [0x400127f1dbbe]
9 /share/software/mpi/hmpi/1.2.1/bisheng2.5.0/hmpi/lib/openmpi/mca_pml_ucx.so(+0x5940)[0x400127e55940]
10 /share/software/mpi/hmpi/1.2.1/bisheng2.5.0/hmpi/lib/openmpi/mca_pm1_ucx.so(mca_pml_ucx_send+0x198) [0x400127e54304]
11 /share/software/mpi/hmpi/1.2.1/bisheng2.5.0/hmpi/lib/libmpi.so.40(ompi_coll_base_sendrecv_actual+0xbc)[0x4001266ffafc]
12 /share/software/mpi/hmpi/1.2.1/bisheng2.5.0/hmpi/lib/libmpi.so.40(ompi_coll_base_sendrecv_intra_bruck+0xac)[0x4001266fe710]
13 /share/software/mpi/hmpi/1.2.1/bisheng2.5.0/hmpi/lib/openmpi/mca_coll_ucx.so(+0x5b08) [0x40012cb25b08]
14 /share/software/mpi/hmpi/1.2.1/bisheng2.5.0/hmpi/lib/libmpi.so.40(mca_coll_base_comm_select+0x880)[0x4001266f3d64]
15 /share/software/mpi/hmpi/1.2.1/bisheng2.5.0/hmpi/lib/libmpi.so.40(ompi_mpi_init+0xe30) [0x40012672a7a4]
16 /share/software/mpi/hmpi/1.2.1/bisheng2.5.0/hmpi/lib/libmpi.so.40(MPI_Init+0xa8) [0x4001266d8468]
17 hello_mpi() [0x4008c0]
18 /usr/lib64/libc.so.6(__libc_start_main+0xe0) [0x400126813f40]
19 hello_mpi() [0x4007dc]
================================
```

作业错误日志有“failed to get peer address”：

```
[1693797506.380997] [agent289:3924149:0] ib_device.c:1252 UCX ERROR ibv_create_ah(dlid=49152 sl=0 port=1 src_path_bits=0 dgid=::ffff:192.168.1.115 sgid index=5 traffic class=106) on mlx5 0 failed: Connection timed out
[1693797506.384196] [agent276:1958414:0] ib_device.c:1252 UCX ERROR ibv_create_ah(dlid=49152 sl=0 port=1 src_path_bits=0 dgid=::ffff:192.168.1.62 sgid_index=5 traffic_class=106) on mlx5_0 failed: Connection timed out
```

**可能原因<a name="title6587mcpsimp"></a>**

- 报错信息为MPI的UCX模块ibv_create_ah部分报出，原因为未在超时时间内获取对端地址。
- 交换机的ARP防攻击特性，默认配置为限制同一个源IP在1秒内发送的ARP报文数量为30个。Hyper MPI大规模（100+节点）作业启动建链，1秒内会超过30个ARP报文（无ARP缓存情况下），导致ARP丢包，最终导致MPI建链超时。
- 通过Linux本地ARP缓存表，本地缓存对端地址后，可以从本地ARP表中获取对端地址，无需再次发送ARP请求。

**恢复步骤<a name="title6593mcpsimp"></a>**

计算节点配置静态ARP表项。

## 由于网卡配置不当引起的超时报错：connect... failed: Connection timed out<a name="ZH-CN_TOPIC_0000002501373234"></a>

**现象描述<a name="title4746mcpsimp"></a>**

多节点运行MPI作业，作业无法正常运行，返回如下报错信息：

```
[1703209660.081479] [node167:2042308:0] sock.c:272 UCX ERROR connect(fd=37, dest_addr=66.66.66.168:49703) failed: Connection timed out
[node167:2042308] pml_ucx.c:426 Error: ucp_ep_create(proc=0) failed: Destination is unreachable
```

**可能原因<a name="title4750mcpsimp"></a>**

- 防火墙没有关闭，导致建链失败。
- 如果使用RoCE网络，可能是RoCE网络没有配置，网口没有指定IP地址，通过show_gids命令检查发现RoCE网口没有配置IP地址。

    ```
    DEV	PORT	INDEX	GID	                                IPv4	        VeR	DEV
    ---     ----    -----   ---                                     ------------    ---     ---
    mlx5_0  1       0       fe80:0000:0000:0000:0ac0:ebff:fe8c:23b8                 v1      enplsOfOnp0
    mlx5_0  1       1       fe80:0000:0000:0000:0ac0:ebff:fe8c:23b8	                v2      enp1s0fOnp0
    mlx5_1  1       0       fe80:0000:0000:0000:0ac0:ebff:fe8c:23b9	                v1      enp1s0f1npl
    mlx5_1	1       1       fe80:0000:0000:0000:0ac0:ebff:fe8c:23b9	                v2      enp1s0f1npl
    n gids found=4
    ```

**恢复步骤<a name="title4763mcpsimp"></a>**

- 关闭防火墙。
- 配置RoCE网络。

    ```
    DEV	PORT	INDEX	GID	                                IPv4	        VeR	DEV
    ---     ----    -----   ---                                     ------------    ---     ---
    mlx5_0  1       0       fe80:0000:0000:0000:0ac0:ebff:fe8c:23b8                 v1      enplsOfOnp0
    mlx5_0  1       1       fe80:0000:0000:0000:0ac0:ebff:fe8c:23b8	                v2      enp1s0fOnp0
    mlx5_1  1       0       fe80:0000:0000:0000:0ac0:ebff:fe8c:23b9 xx.xx.xx.xxx    v1      enp1s0f1npl
    mlx5_1  1       1       fe80:0000:0000:0000:0ac0:ebff:fe8c:23b9 xx.xx.xx.xxx    v2      enp1s0f1npl
    n gids found=4
    ```

## 由于丢包等网络问题造成的UCP request timeout超时报错<a name="ZH-CN_TOPIC_0000002533333087"></a>

**现象描述<a name="title3237mcpsimp"></a>**

MPI运行过程中卡死，卡死超过五分钟后打印超时警告，日志信息如下：

```
UCP request timeout! request tag *** local proc: *** peer proc: *** peer hostname: ***
```

**可能原因<a name="title3241mcpsimp"></a>**

- 使用RoCE网络运行，但是没有配置网卡侧和交换机侧的无损网络，导致通信过程中丢包。
- 计算节点间的网络线路出现故障。

**恢复步骤<a name="title3246mcpsimp"></a>**

1. 在日志信息中获取发生超时的请求中对端进程所在计算节点。
2. 如果没有配置网卡侧和交换机侧的无损网络，需要配置后再运行作业。
3. 如果无损网络没有问题，排查出错节点间的网络线路是否有问题。
4. 如果网络线路没问题，检查网卡侧或交换机侧的丢包记录，确认硬件上是否丢包。
5. 如果物理链路和硬件配置上未排查出问题，且使用RC协议，则可以使用UD协议暂时规避问题（RC依赖硬件的重传，而UD软件上会做重传）。

## 由于丢包等网络原因引起的UD超时报错：UD endpoint ...... unhandled timeout error<a name="ZH-CN_TOPIC_0000002533293135"></a>

**现象描述<a name="title3480mcpsimp"></a>**

运行MPI作业时，报错如下：

```
[arm-129:435170:0:435170]       ud_ep.c:262  Fatal: UD endpoint 0x6c29690 to <no debug data>: unhandled timeout error
==== backtrace (tid: 435170) ====
 0  /workspace/cw/ccsuite/hmpi/install/hucx/lib/libucs.so.0(ucs_handle_error+0x250) [0x4000237b3630]
 1  /workspace/cw/ccsuite/hmpi/install/hucx/lib/libucs.so.0(ucs_fatal_error_message+0xd0) [0x4000237b0940]
 2  /workspace/cw/ccsuite/hmpi/install/hucx/lib/libucs.so.0(+0x1fa08) [0x4000237b0a08]
 3  /workspace/cw/ccsuite/hmpi/install/hucx/lib/ucx/libuct_ib.so.0(+0x475a8) [0x4000238795a8]
 4  /workspace/cw/ccsuite/hmpi/install/hucx/lib/libucs.so.0(+0x18d10) [0x4000237a9d10]
 5  /workspace/cw/ccsuite/hmpi/install/hucx/lib/libucp.so.0(ucp_worker_progress+0x60) [0x4000236f47b0]
 6  /workspace/cw/ccsuite/hmpi/install/hmpi/lib/libopen-pal.so.40(opal_progress+0x38) [0x4000223cbef8]
 7  /workspace/cw/ccsuite/hmpi/install/hmpi/lib/libmpi.so.40(ompi_mpi_init+0xc78) [0x4000220be608]
 8  /workspace/cw/ccsuite/hmpi/install/hmpi/lib/libmpi.so.40(MPI_Init+0x64) [0x400022066404]
 9  /workspace/cw/cwScript/mpijob/bcast_sleep_accurate() [0x400a6c]
10  /usr/lib64/libc.so.6(+0x2afbc) [0x400022146fbc]
11  /usr/lib64/libc.so.6(__libc_start_main+0x94) [0x400022147094]
12  /workspace/cw/cwScript/mpijob/bcast_sleep_accurate() [0x400930]
=================================
[arm-129:435170] *** Process received signal ***
[arm-129:435170] Signal: Aborted (6)
[arm-129:435170] Signal code:  (-6)
[arm-129:435170] [ 0] linux-vdso.so.1(__kernel_rt_sigreturn+0x0)[0x400021fd393c]
[arm-129:435170] [ 1] /usr/lib64/libc.so.6(+0x80e78)[0x40002219ce78]
[arm-129:435170] [ 2] /usr/lib64/libc.so.6(raise+0x1c)[0x400022158cfc]
[arm-129:435170] [ 3] /usr/lib64/libc.so.6(abort+0xe0)[0x400022146d2c]
[arm-129:435170] [ 4] /workspace/cw/ccsuite/hmpi/install/hucx/lib/libucs.so.0(+0x1f944)[0x4000237b0944]
[arm-129:435170] [ 5] /workspace/cw/ccsuite/hmpi/install/hucx/lib/libucs.so.0(+0x1fa08)[0x4000237b0a08]
[arm-129:435170] [ 6] /workspace/cw/ccsuite/hmpi/install/hucx/lib/ucx/libuct_ib.so.0(+0x475a8)[0x4000238795a8]
[arm-129:435170] [ 7] /workspace/cw/ccsuite/hmpi/install/hucx/lib/libucs.so.0(+0x18d10)[0x4000237a9d10]
[arm-129:435170] [ 8] /workspace/cw/ccsuite/hmpi/install/hucx/lib/libucp.so.0(ucp_worker_progress+0x60)[0x4000236f47b0]
[arm-129:435170] [ 9] /workspace/cw/ccsuite/hmpi/install/hmpi/lib/libopen-pal.so.40(opal_progress+0x38)[0x4000223cbef8]
[arm-129:435170] [10] /workspace/cw/ccsuite/hmpi/install/hmpi/lib/libmpi.so.40(ompi_mpi_init+0xc78)[0x4000220be608]
[arm-129:435170] [11] /workspace/cw/ccsuite/hmpi/install/hmpi/lib/libmpi.so.40(MPI_Init+0x64)[0x400022066404]
[arm-129:435170] [12] /workspace/cw/cwScript/mpijob/bcast_sleep_accurate[0x400a6c]
[arm-129:435170] [13] /usr/lib64/libc.so.6(+0x2afbc)[0x400022146fbc]
[arm-129:435170] [14] /usr/lib64/libc.so.6(__libc_start_main+0x94)[0x400022147094]
[arm-129:435170] [15] /workspace/cw/cwScript/mpijob/bcast_sleep_accurate[0x400930]
[arm-129:435170] *** End of error message ***
--------------------------------------------------------------------------
mpirun noticed that process rank 5 with PID 435171 on node arm-129 exited on signal 6 (Aborted).
--------------------------------------------------------------------------
```

**可能原因<a name="title3485mcpsimp"></a>**

- 没有使用补丁版本的HUCX源码包，通过调度器指定UCX_TLS=ud，将MPI作业挂起一段时间再恢复，导致超时报错。
- 使用RoCE网络运行，但是没有配置网卡侧和交换机侧的无损网络。
- 计算节点间的网络线路出现了故障。

**恢复步骤<a name="title3491mcpsimp"></a>**

1. 在对应版本HUCX的最新补丁包中已经支持该需求，下载对应版本的补丁包，重新编译安装。
2. 如果没有配置网卡侧和交换机侧的无损网络，需要配置后再运行作业。
3. 如果无损网络没有问题，排查出错节点间的网络线路是否有问题。
4. 如果物理链路和硬件配置上未排查出问题，可以设置-x UCX_UD_TIMER_BACKOFF=1 -x UCX_UD_TIMER_TICK=100ms -x UCX_UD_TIMEOUT=600s增大超时时间，暂时规避问题。

## 运行报错failed to bind memory，但应用仍可以正常结束<a name="ZH-CN_TOPIC_0000002501533088"></a>

**现象描述<a name="title4232mcpsimp"></a>**

在单节点或者多节点运行MPI作业，指定--bind-to core，报错“failed to bind memory”。

```
--------------------------------------------------------------------------
WARNING: Open MPI tried to bind a process but failed.  This is a
warning only; your job will continue, though performance may
be degraded.

  Local host:        node175
  Application name:  /root/tqa/osu-micro-benchmarks-7.1-1/c/mpi/collective/blocking/osu_bcast
  Error message:     failed to bind memory
  Location:          rtc_hwloc.c:447

--------------------------------------------------------------------------
[node175:06049] 63 more processes have sent help message help-orte-odls-default.txt / memory not bound
[node175:06049] Set MCA parameter "orte_base_help_aggregate" to 0 to see all help / error messages
```

**可能原因<a name="title4236mcpsimp"></a>**

节点上没有插满内存条，导致部分NUMA node没有绑定内存，可以通过numactl --hardware命令检查。

```
available: 4 nodes (0-3)
node 0 cpus: 0 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19 20 21 22 23 24 25 26 27 28 29 30 31
node 0 size: 31566 MB
node 0 free: 30548 MB
node 1 cpus: 32 33 34 35 36 37 38 39 40 41 42 43 44 45 46 47 48 49 50 51 52 53 54 55 56 57 58 59 60 61 62 63
node 1 size: 0 MB
node 1 free: 0 MB
node 2 cpus: 64 65 66 67 68 69 70 71 72 73 74 75 76 77 78 79 80 81 82 83 84 85 86 87 88 89 90 91 92 93 94 95
node 2 size: 31049 MB
node 2 free: 29424 MB
node 3 cpus: 96 97 98 99 100 101 102 103 104 105 106 107 108 109 110 111 112 113 114 115 116 117 118 119 120 121 122 123 124 125 126 127
node 3 size: 0 MB
node 3 free: 0 MB
node distances:
node   0   1   2   3
  0:  10  12  35  37
  1:  12  10  37  40
  2:  35  37  10  12
  3:  37  40  12  10
```

其中node1和node3均没有绑定内存。

**恢复步骤<a name="title4242mcpsimp"></a>**

1. 进程规模较小的情况下，可以尝试指定rankfile，避免进程绑定在没有内存的NUMA上。
2. 插满内存条。

## Allgatherv算法4指定TCP传输，np大规格执行报错<a name="ZH-CN_TOPIC_0000002533293137"></a>

**现象描述<a name="title3075mcpsimp"></a>**

集合操作Allgatherv算法4执行传输模式为TCP，多节点满核启动进程报错：

运行失败示例如下：

```bash
mpirun --allow-run-as-root --timeout 350 -np 1024 -N 128 --hostfile ~/hmpifile_2021/hostfile/hf8 -x UCX_TLS=tcp -x UCG_PLANC_UCX_ALLGATHERV_ATTR=I:4 ~/hmpifile_2021/allgatherv/allgatherv
```

```
Authorized users only. All activities may be monitored and reported.
[hmpi03:04566] pml_ucx.c:428  Error: ucp_ep_create(proc=514) failed: Destination is unreachable
[hmpi03:04563] pml_ucx.c:428  Error: ucp_ep_create(proc=515) failed: Destination is unreachable
[1684893155.703980] [hmpi06:4797 :1]         tcp_cm.c:749  UCX  WARN  tcp_iface 0x3c6e6b10: connection establishment for socket fd 755 from <invalid address family> to 192.168.0.1:51311 was unsuccessful
[1684893155.703997] [hmpi06:4797 :1]         tcp_cm.c:749  UCX  WARN  tcp_iface 0x3c6e6b10: connection establishment for socket fd 755 from <invalid address family> to 192.168.0.1:51311 was unsuccessful
[1684893256.847887] [hmpi05:11722:0]         tcp_cm.c:705  UCX  ERROR tcp_ep 0x86843a0: reached maximum number of connection retries (25)
```

**可能原因<a name="title3082mcpsimp"></a>**

TCP建链产生的软中断重度负载，导致CPU无法处理，所以TCP建链超时。对于Allgatherv线性算法，为TCP本身的限制，属于正常现象。

**恢复步骤<a name="title3085mcpsimp"></a>**

Allgatherv使用TCP传输模式时，优先使用其他算法。

## Allreduce算法8精度问题导致多次执行结果不一致<a name="ZH-CN_TOPIC_0000002501533090"></a>

**现象描述<a name="title5607mcpsimp"></a>**

应用指定集合操作Allreduce算法8进行多次重复计算，每次浮点计算结果不一致。

**可能原因<a name="title5610mcpsimp"></a>**

Allreduce算法8由于自身算法特性，导致规约顺序无法固定，影响浮点计算的精度。

**恢复步骤<a name="title5613mcpsimp"></a>**

对于精度要求较高的场景，通过指定Allreduce算法1可以规避，保障应用精度一致。

## 超线程环境中rank进程未绑定至逻辑核上<a name="ZH-CN_TOPIC_0000002501373238"></a>

**现象描述<a name="title4135mcpsimp"></a>**

超线程环境中rank进程未绑定至逻辑核上。

**可能原因<a name="title4138mcpsimp"></a>**

- 若不指定“--bind-to”的值，Hyper MPI默认其值为“core”。这将导致rank进程绑定在物理核上，而不是逻辑核上。

>![](public_sys-resources/icon-note.gif) **说明：**
>“--bind-to”的取值中“core”和“hwthread”定义如下：
>- core：将rank进程绑定至物理核。
>- hwthread：将rank进程绑定至逻辑核。

- 将“--bind-to”的值指定为“core”，导致rank进程绑定在物理核上，而不是逻辑核上。

**恢复步骤<a name="title4152mcpsimp"></a>**

将rank进程绑定至逻辑核上，需要将“--bind-to”的值指定为“hwthread”，示例如下：

```bash
mpirun -np 4 --bind-to hwthread osu_bcast
```

>![](public_sys-resources/icon-note.gif) **说明：**
>若需要将rank进程按照逻辑核进行分布，则需要将“--bind-to”和“--map-by”的值均指定为“hwthread”，示例如下：
>```bash
>mpirun -np 4 --map-by hwthread --bind-to hwthread osu_bcast
>```

## UCX版本不匹配告警<a name="ZH-CN_TOPIC_0000002533333091"></a>

**现象描述<a name="title6569mcpsimp"></a>**

运行时报错：

```
UCX WARN UCP version is incompatible, required:x.xx, actual:x.xx
```

**可能原因<a name="title6573mcpsimp"></a>**

在某个版本的UCX上构建的XUCG和Hyper MPI，但是运行时却警告使用的是另一个版本的UCX，一般是由于系统目录已经存在一个UCX，并且构建XUCG前没有设置正确的UCX环境变量，导致XUCG依赖了错误的UCX版本。

**恢复步骤<a name="title6576mcpsimp"></a>**

严格按照用户指南构建Hyper MPI，构建XUCG前正确设置UCX的环境变量。

## UCP请求超时<a name="ZH-CN_TOPIC_0000002533293139"></a>

**现象描述<a name="title2988mcpsimp"></a>**

测试OSU集合通信osu_iallgather和osu_iallgatherv时，当size大于32768，UCP request timeout。

**可能原因<a name="title2991mcpsimp"></a>**

尝试使用开源Open MPI 4.1.1+Open UCX 1.15.0的环境运行指令，也会出现相同问题，说明问题发生在开源组件上。可能是由于bcopy进行分包，同时默认的接收队列长度不足，导致数据包未被接收。

**恢复步骤<a name="title2994mcpsimp"></a>**

在运行命令中添加参数“-x UCX_RNDV_THRESH=8192”。

## 运行osu_alltoall/osu_alltoallv/osu_alltoallw/osu_ialltoall/osu_ialltoallv/osu_ialltoallw时出现内存耗尽问题<a name="ZH-CN_TOPIC_0000002501533092"></a>

**现象描述<a name="title3593mcpsimp"></a>**

在满核（核数576、内存约500GB）下运行osu_alltoall/osu_alltoallv/osu_alltoallw/osu_ialltoall/osu_ialltoallv/osu_ialltoallw，当使用默认的max_message_size（1MB）时，会出现内存耗尽问题。

**可能原因<a name="title3596mcpsimp"></a>**

通过实测及理论分析，运行osu_alltoall/osu_alltoallv/osu_alltoallw/osu_ialltoall/osu_ialltoallv/osu_ialltoallw时，会申请较多的内存，内存占用主要包含以下2个方面：

1. 每个进程需要申请sendbuf和recvbuf两块内存，每个大小为：

    bufsize = options.max_message_size * numprocs（需要按PAGESIZE对齐）

    如果指定-c参数，则需要额外申请expected_buffer和temp_buffer两块内存，大小和sendbuf、recvbuf的大小相等。

2. UM通信所需要的内存size_um。

每个节点需要的内存大小：

- 不指定-c参数：![](figures/zh-cn_image_0000002501373252.png)
- 指定-c参数：![](figures/zh-cn_image_0000002533333105.png)

osu_alltoall默认的max_message_size为1MB，按单节点2p、进程数575计算，最少需要650GB，远远大于单节点16根32GB满插内存。

>![](public_sys-resources/icon-note.gif) **说明：**
>在上述计算中：
>- UM通信所需要的内存size_um约为4GB。
>- 单节点满插实际可用内存为471GB。

**恢复步骤<a name="title3617mcpsimp"></a>**

根据上述公式合理设置max_message_size。例如按最大16节点满核（每个节点的进程数576、内存500GB）计算，在指定-c参数时，建议设置"-m 16384"将max_message_size设置为16KB。

>![](public_sys-resources/icon-note.gif) **说明：**
>除了通过上述解决方案规避之外，还可以修改用例/应用源码，在调用MPI_Alltoall/MPI_Alltoallv/MPI_Alltoallw/MPI_Ialltoall/MPI_Ialltoallv/MPI_Ialltoallw接口时，将sbuf修改为MPI_IN_PLACE，以降低这些接口使用的内存规模。

## 运行Alltoallv算法2报错：gatherv phase don't support displs >= 2^31 bytes<a name="ZH-CN_TOPIC_0000002501373240"></a>

**现象描述<a name="title2975mcpsimp"></a>**

运行Alltoallv算法2（node-aware plummer）报错如下：

```
Alltoallv node-aware plummer gatherv phase don't support displs >= 2^31 bytes
```

**可能原因<a name="title2979mcpsimp"></a>**

算法不支持节点内所有进程sendcounts总和超过2^31的场景，详见《操作指南》的[场景十五：Alltoallv集合操作节点内所有进程sendcounts总和超过2^31](操作指南.md#section157041038112412)。

例如，运行osu应用时，进程数为128，节点数为2，每节点64进程，节点内所有进程sendcounts总和为128*64*count（count为每个sendcounts的值，即发送数据个数，osu中所有sendcounts都相同），当count达到256K时，sendcounts总和为2G，超过2^31，此场景会报出错误日志并退出作业。

**恢复步骤<a name="title2984mcpsimp"></a>**

sendcounts不能超过Alltoallv算法2的限制，或者改用Alltoallv算法1（Ladd）。

## 环境open files值较大时导致Hyper MPI启动慢<a name="ZH-CN_TOPIC_0000002533333093"></a>

**现象描述<a name="title4819mcpsimp"></a>**

环境ulimit中open files值太大（如1073741816），Hyper MPI在多节点上执行任务，mpirun命令会停滞3分钟。

**可能原因<a name="title4822mcpsimp"></a>**

执行SSH之前需要遍历并关闭所有的fd（文件描述符），当环境中使用ulimit -n命令设置的open files太大时，Hyper MPI的启动时延会增加。

**恢复步骤<a name="title4826mcpsimp"></a>**

1. <a name="p4827mcpsimp"></a>排查是否由于fdmax值过大引起Hyper MPI启动时延慢，排查方法如下：

    在运行命令中添加--mca plm_base_verbose 11参数打开日志开关，在打印内容中查找“plm:rsh: close max fd”字段内容，查看当前fdmax值。通常当fdmax值大于1073741816时，启动时延将大于3min，值越大，时延呈线性增加。

2. 若由于fdmax值过大引起Hyper MPI启动时延慢，可以根据需要使用ulimit -n open files值命令修改当前的open files值，fdmax值会取“当前fd的最大值”与“open files值”的更小者，然后参考[步骤1](#p4827mcpsimp)查看修改的fdmax值是否生效。

## UCX使用SDMA时，报错：UCX ERROR Failed to create sdma_device[0] handle<a name="ZH-CN_TOPIC_0000002533293141"></a>

**现象描述<a name="title2083mcpsimp"></a>**

UCX使用SDMA时，出现如下报错：

```
UCX ERROR Failed to create sdma_device[0] handle
```

**可能原因<a name="title2087mcpsimp"></a>**

在开启SMMU的环境中，UCX的sm传输层默认会选择SDMA作为共享内存进行数据传输，单IO-Die中SDMA内核驱动默认总通道数为160个，其中包含独立通道数和共享通道数。MPI每启动一个业务进程，UCX会申请该进程所在IO-Die的一个SDMA共享通道。如果SDMA没有申请共享通道，MPI会在初始化阶段报错退出。如果通过命令参数-x UCX_SDMA_SHARED_CHANNEL_MODE=n选择独立通道模式，而SDMA独立通道数量申请不足，MPI同样会在初始化阶段报错退出。

**恢复步骤<a name="title2090mcpsimp"></a>**

在使用SDMA运行业务之前，需要检查单IO-Die中SDMA内核共享通道是否大于0；如果采用独立通道模式，则需要根据业务规模手动修改SDMA内核独立通道数。由于单IO-Die中SDMA内核共享通道数和独立通道数默认总共为160个，因此可以通过修改共享通道数来间接修改独立通道数。修改方法如下：

1. 查看当前单IO-Die中SDMA内核共享通道数。

    ```bash
    cat /sys/module/sdma_dae/parameters/share_chns
    ```

    ```
    16
    ```

2. 移除SDMA内核模块。

    ```bash
    rmmod sdma_dae
    ```

3. 重新插入SDMA内核模块，并修改共享通道数。
    - **例1**

        ```bash
        modprobe sdma_dae share_chns=160
        ```

        例如，修改共享通道数为160个，则独立通道数为0个，因此该配置允许MPI在单IO-Die中启动SDMA业务进程。

    - **例2**

        ```bash
        modprobe sdma_dae share_chns=8
        ```

        例如，修改共享通道数为8个，则独立通道数为152个，因此该配置允许MPI在使用-x UCX_SDMA_SHARED_CHANNEL_MODE=n时，在单IO-Die中最多启动152个业务进程。

## 运行MPI作业，指定传输协议为RC或者UD时创建qp报错：Invalid argument<a name="ZH-CN_TOPIC_0000002501533094"></a>

**现象描述<a name="title5586mcpsimp"></a>**

运行MPI作业，指定传输协议为RC或者UD时创建qp报错：

```
UCX ERROR Failed to create RC QP TX wr:256 sge:5 in1:64 resp:64 RX wr:0 sge:1 resp:64: Invalid argument failed: Invalid argument
UCX ERROR Failed to create UD QP TX wr:256 sge:6 inl:64 resp:0 RX wr:4096 sge:1 resp:0: Invalid argument failed: Invalid argument
```

**可能原因<a name="title5590mcpsimp"></a>**

当前BIOS配置不支持较多的sge，因为UCX中RC协议默认使用的sge值为5，UD协议默认使用的sge值为6。通过执行ibv_devinfo -v命令可以查看当前网口配置支持的最大值max_sge。

```
max_sge:    2
```

**恢复步骤<a name="title5595mcpsimp"></a>**

在执行命令中增加参数-x UCX_RC_VERBS_TX_MIN_SGE=2 -x UCX_UD_VERBS_TX_MIN_SGE=1。

其中，UCX_RC_VERBS_TX_MIN_SGE配置为ibv_devinfo -v命令查询出的max_sge值；UCX_UD_VERBS_TX_MIN_SGE配置为max_sge-1。

## 运行MPI作业，指定传输协议为RC或者UD时创建qp报错：No space left on device<a name="ZH-CN_TOPIC_0000002501373242"></a>

**现象描述<a name="title3404mcpsimp"></a>**

运行MPI作业，指定传输协议为RC或者UD时创建qp报错：

```
UCX ERROR Failed to create RC QP TX wr:256 sge:5 in1:64 resp:64 RX wr:0 sge:1 resp:64: No space left on device failed: No space left on device
UCX ERROR Failed to create UD QP TX wr:256 sge:6 inl:64 resp:0 RX wr:4096 sge:1 resp:0: No space left on device failed: No space left on device
```

**可能原因<a name="title3408mcpsimp"></a>**

当MPI作业的建链数过大，所需qp数量超过硬件最大限制而资源不足时，会发生该报错。通过执行ibv_devinfo -v命令可以查看网口能够创建的最大qp数量max_qp。

```
max_qp:    1048576
```

**恢复步骤<a name="title3413mcpsimp"></a>**

为了确保MPI作业能够正常运行，可以尝试从以下两个方面进行优化：

- 增加MPI作业使用的网口数量，以减少单一网口所需创建的qp数量。例如，使用两个及以上网口进行通信。
- 减少MPI作业所需qp数量，例如，尝试优化进程排布以减少建链数。

## 运行MPI作业，并启用Stars集合通信卸载，指定Stars传输协议为rc_acc时报错：ibv_wr_complete fail, ret 12<a name="ZH-CN_TOPIC_0000002533333095"></a>

**现象描述<a name="title3256mcpsimp"></a>**

运行MPI作业，并使能Stars集合通信卸载，指定Stars传输协议为rc_acc时报错：

```
ibv_wr_complete fail, ret 12
```

**可能原因<a name="title3260mcpsimp"></a>**

Stars部分算法（如Bcast算法3、4，Allgatherv算法1）在ibv qp上下发的任务数较多，在作业进程数较大的场景下可能产生qp队列溢出的情况，造成以上报错。

**恢复步骤<a name="title3263mcpsimp"></a>**

- 增大Stars RC qp队列深度，可通过“UCG_PLANC_STARS_RC_TX_QUEUE_LEN”参数设置，默认为1024，建议设置为8192。
- 建议使用Stars卸载时单通信域进程不超过1024进程。

## 运行MPI作业，网卡驱动报错：transport retry counter exceeded<a name="ZH-CN_TOPIC_0000002533293143"></a>

**现象描述<a name="title4480mcpsimp"></a>**

运行MPI作业，网卡驱动报错：

```
rc_verbs_iface.c:120 send completion with error: transport retry counter exceeded [qpn 0x272 wrid 0x1 vendor_err 0x15]
```

**可能原因<a name="title4484mcpsimp"></a>**

HUCX中的传输层RC不会在软件中做重试，而是借助网卡的硬件重试机制；HUCX在初始化传输层时会配置默认的RC超时时间与重试次数，当数据在集群中传输较慢时，如果超出配置的总超时时间，网卡会返回给HUCX超时事件，HUCX获取到对应超时事件后退出应用。

**恢复步骤<a name="title4487mcpsimp"></a>**

- 增大RC单次请求超时时间，可通过“UCX_RC_TIMEOUT”参数设置，默认为1s。
- 增大RC超时的重传次数，可通过“UCX_RC_RETRY_COUNT”参数设置，默认为7次。

>![](public_sys-resources/icon-note.gif) **说明：**
>需结合网络实际延迟合理设置上述两个参数。
>- 若参数设置过大，则会延迟网卡的故障检测，占用系统资源。
>- 若参数设置过小，在某些场景（例如网络链路发生拥塞）下会导致网卡超时，应用不稳定，性能下降。
>- 若遇到超时错误，建议逐步增大该值并观察结果，合理值需略高于网络最大延迟，避免极端调高。

## 管理、计算网卡都使用板载网卡并安装RDMA驱动，跑多节点OSU集合通信测试不指定网卡报错<a name="ZH-CN_TOPIC_0000002501533096"></a>

**现象描述<a name="title3759mcpsimp"></a>**

管理、计算网卡都使用板载网卡并安装RDMA驱动，在多节点OSU集合通信测试中，不指定网卡会报错，报错信息中提示流量走到管理口：

```
[node35:1880003:0:1880003]       ud_ep.c:282  Fatal: UD endpoint 0xaaaae8a908c0 to :0: unhandled timeout error with local dev name:roceo1 remote dev gid:[subnet prefix:0 interface id:19004742ffff0000]
```

**可能原因<a name="title3763mcpsimp"></a>**

板载网卡驱动将管理网口和计算网口都识别为RDMA网口，HMPI不同进程可能分别选择管理网口和计算网口进行通信，由于管理网络和计算网络不通导致报错。

**恢复步骤<a name="title3766mcpsimp"></a>**

在运行MPI应用时只指定计算网口为可用的RDMA网口，排除管理网口。

## 满核运行集合通信(i)osu_alltoall(v)/(i)osu_scatter(v)/(i)osu_gather(v)节点卡住挂死<a name="ZH-CN_TOPIC_0000002501373244"></a>

**现象描述<a name="title5566mcpsimp"></a>**

在满核下运行 (i)osu_alltoall(v)/(i)osu_scatter(v)/(i)osu_gather(v)，当使用默认的max_message_size（1MB）时，节点会卡住挂死。

**可能原因<a name="title5569mcpsimp"></a>**

运行集合通信需要的内存超出节点实际内存。下图给出了不同OSU版本部分集合通信占用内存的情况。

**图 1** 不同OSU版本节点内占用内存分析<a name="fig132mcpsimp"></a>
![](figures/不同OSU版本节点内占用内存分析.png "不同OSU版本节点内占用内存分析")

>![](public_sys-resources/icon-note.gif) **说明：**
>- PPN -- 每个节点的进程数。
>- np -- 总进程数。
>- max_msg_size -- 指定集合通信最大包长。

**恢复步骤<a name="title5582mcpsimp"></a>**

根据单节点实际内存，代入不同OSU版本的(i)osu_alltoall(v)/(i)osu_scatter(v)/(i)osu_gather(v)内存占用公式中计算max_msg_size，在mpirun命令中通过-m参数指定最大包长的值。

## 在MPI进程中使用fork方法新建进程，导致运行时报错<a name="ZH-CN_TOPIC_0000002533333097"></a>

**现象描述<a name="title6533mcpsimp"></a>**

在部分服务器上使用MPI运行osu_latency_mp等用例时会有Segment报错，但不影响运行以及功能。报错信息参考：

```
Caught signal 11 (Segmentation fault: address not mapped to object at address 0x3dbaf590)
```

**可能原因<a name="title6537mcpsimp"></a>**

根据[Open MPI官方文档](https://www.open-mpi.org/faq/?category=tuning#fork-warning)，在MPI进程中使用fork()、system()、popen()等操作是不安全的。这是因为这些操作依赖于多种因素，包括操作系统、计算机硬件和网络堆栈。开发人员应尽量避免在MPI应用程序中调用此类非安全操作。

**规避方法<a name="title6541mcpsimp"></a>**

在部分网卡上，可以通过禁用DC协议来规避。

```bash
-x UCX_TLS=^dc
```

## 第三方驱动问题导致多节点MPI运行报错<a name="ZH-CN_TOPIC_0000002799615166"></a>

**现象描述<a name="zh-cn_topic_0000002533333097_title6533mcpsimp"></a>**

在部分驱动上使用MPI运行osu_alltoall等用例时会有创建QP报错。报错信息参考：

```
[1796111446.577552] [node-191:371476:0]      ib_mlx5_dv.c:424  UCX  ERROR   mlx5dv_devx_obj_create(QP) failed on mlx5_0, syndrome 0x19c6d6: Remote I/O error
```

**可能原因<a name="zh-cn_topic_0000002533333097_title6537mcpsimp"></a>**

第三方驱动问题。

**规避方法<a name="section98161913113010"></a>**

可以通过增加参数来规避。

```bash
-x UCX_MAX_RNDV_RAILS=1
```


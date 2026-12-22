import os

from balsam.platform.compute_node import AuroraNode

from .app_run import SubprocessAppRun


class AuroraRun(SubprocessAppRun):
    """
    https://www.open-mpi.org/doc/v3.0/man1/mpiexec.1.php
    """

    compute_node_cls = AuroraNode

    # Aurora nodes have two sockets: cores 0-51 are on socket 0 and cores 52-103 are on socket 1
    # (cores 0 and 52 are reserved for the system and are not in AuroraNode.cpu_ids)
    first_socket1_cpu = 52

    def _ranks_per_socket(self) -> tuple[int, int]:
        # Split the ranks on a node between the two sockets.  Socket 0 gets the extra rank
        # when ranks_per_node is odd.
        ranks_on_socket0 = (self._ranks_per_node + 1) // 2
        ranks_on_socket1 = self._ranks_per_node - ranks_on_socket0
        return ranks_on_socket0, ranks_on_socket1

    def get_cpus_per_rank(self) -> int:
        # Single node jobs: use the cpus assigned to the job by AuroraNode.assign()
        if self._node_spec.cpu_ids[0]:
            return super().get_cpus_per_rank()

        # Multi-node jobs have whole nodes.  A job with one rank per node gets every cpu on the node.
        if self._ranks_per_node == 1:
            return len(self.compute_node_cls.cpu_ids)

        # Otherwise, half the ranks go on each socket and every rank gets the same number of cpus,
        # so that no rank has cpus on both sockets.
        socket0_cpus = [cpu for cpu in self.compute_node_cls.cpu_ids if cpu < self.first_socket1_cpu]
        ranks_on_socket0, ranks_on_socket1 = self._ranks_per_socket()
        cpus_per_rank = len(socket0_cpus) // ranks_on_socket0

        # If there are more ranks than cpus on a socket, fall back to the number of cores
        # per rank from the threading settings
        if not cpus_per_rank:
            cpus_per_rank = max(1, int(self._threads_per_rank // self._threads_per_core))
        return cpus_per_rank

    def _build_cmdline(self) -> str:
        node_ids = [h for h in self._node_spec.hostnames]

        if "cpu_bind" in self._launch_params.keys():
            cpu_bind = self._launch_params.get("cpu_bind")
        elif "--cpu-bind" in self._launch_params.keys():
            cpu_bind = self._launch_params.get("--cpu-bind")
        else:
            # Here we grab the cpu_ids assigned to the job in the NodeSpec object
            # If this is not set in NodeSpec (it is only set for single node jobs),
            # then we take the cpu_id list from the Aurora ComputeNode subclass,
            # assuming the job will have use of all the cpus in nodes assigned to it.
            cpu_ids = self._node_spec.cpu_ids[0]
            cpus_per_rank = self.get_cpus_per_rank()
            if not cpu_ids:
                cpu_ids = self.compute_node_cls.cpu_ids
                if self._ranks_per_node > 1:
                    # Multi-node job: take each socket's ranks from the start of that socket,
                    # so that the blocks of cpus_per_rank below never cross from socket 0 to socket 1.
                    # With 12 ranks per node this gives the layout in the ALCF docs:
                    # 1-8:9-16:...:41-48:53-60:...:93-100
                    socket0_cpus = [cpu for cpu in cpu_ids if cpu < self.first_socket1_cpu]
                    socket1_cpus = [cpu for cpu in cpu_ids if cpu > self.first_socket1_cpu]
                    ranks_on_socket0, ranks_on_socket1 = self._ranks_per_socket()
                    cpu_ids = (
                        socket0_cpus[: ranks_on_socket0 * cpus_per_rank]
                        + socket1_cpus[: ranks_on_socket1 * cpus_per_rank]
                    )

            if len(cpu_ids) < self._ranks_per_node * cpus_per_rank:
                # There are not enough cpus for every rank to get cpus_per_rank of them,
                # so don't bind the ranks to cpus
                cpu_bind = "none"
            else:
                cpu_bind_list = ["list"]
                for irank in range(self._ranks_per_node):
                    cpu_bind_list.append(":")
                    for i in range(cpus_per_rank):
                        if i > 0:
                            cpu_bind_list.append(",")
                        cid = str(cpu_ids[i + cpus_per_rank * irank])
                        cpu_bind_list.append(cid)
                        # If the job is using 2 hardware threads per core, we need to add those threads to the list
                        # The additional threads should go in the same ascending order (threads 0 and 104 are on the
                        # same physical core, threads 103 and 207 are on the same physical core)
                        if self._threads_per_core == 2:
                            cpu_bind_list.append(",")
                            cid = str(cpu_ids[i + cpus_per_rank * irank] + 52 * 2)
                            cpu_bind_list.append(cid)
                cpu_bind = "".join(cpu_bind_list)

        launch_params = []
        for k in self._launch_params.keys():
            if k != "cpu_bind" and k != "--cpu-bind":
                launch_params.append(str(self._launch_params[k]))
        # The value of -d depends on the setting of cpu_bind.  If cpu-bind=core, -d is the number of
        # physical cores per rank, otherwise it is the number of hardware threads per rank
        # https://docs.alcf.anl.gov/running-jobs/example-job-scripts/
        depth = self._threads_per_rank
        if "core" == cpu_bind:
            depth = self.get_cpus_per_rank()

        nid_str = ",".join(map(str, node_ids))
        args = [
            "mpiexec",
            "-np",
            self.get_num_ranks(),
            "-ppn",
            self._ranks_per_node,
            "--hosts",
            nid_str,
            "--cpu-bind",
            cpu_bind,
            "-d",
            depth,
            *launch_params,
            "--genvall",
            self._cmdline,
        ]
        return " ".join(str(arg) for arg in args)

    # Overide default because aurora/sunspot does not use CUDA
    def _set_envs(self) -> None:
        envs = os.environ.copy()
        envs.update(self._envs)
        envs["OMP_NUM_THREADS"] = str(self._threads_per_rank)

        # Check the assigned GPU ID list from the first compute node:
        gpu_ids = self._node_spec.gpu_ids[0]
        if gpu_ids:
            gpu_hierarchy_type = os.environ.get("ZE_FLAT_DEVICE_HIERARCHY", "COMPOSITE")
            selected_gpu_hierarchy_type = "COMPOSITE" if "." in gpu_ids[0] else "FLAT"
            if gpu_hierarchy_type != selected_gpu_hierarchy_type:
                gpu_ids = self._convert_gpu_bindings(gpu_ids)

            envs["ZE_ENABLE_PCI_ID_DEVICE_ORDER"] = "1"
            envs["ZE_AFFINITY_MASK"] = ",".join(map(str, gpu_ids))

        self._envs = envs

import os

from balsam.platform.compute_node import AuroraNode

from .app_run import SubprocessAppRun

class AuroraRun(SubprocessAppRun):
    """
    https://www.open-mpi.org/doc/v3.0/man1/mpiexec.1.php
    """

    def _build_cmdline(self) -> str:
        node_ids = [h for h in self._node_spec.hostnames]

        if "cpu_bind" in self._launch_params.keys():
            cpu_bind = self._launch_params.get("cpu_bind")
        elif "--cpu-bind" in self._launch_params.keys():
            cpu_bind = self._launch_params.get("--cpu-bind")
        else:
            # Here we grab the cpu_ids assigned to the job in the NodeSpec object
            # If this is not set in NodeSpec (it is only set for single node jobs),
            # then we take the cpu_id list from the Polaris ComputeNode subclass,
            # assuming the job will have use of all the cpus in nodes assigned to it.
            cpu_ids = self._node_spec.cpu_ids[0]
            aurora_node = AuroraNode(self._node_spec.node_ids[0], self._node_spec.hostnames[0])
            if not cpu_ids:
                cpu_ids = aurora_node.cpu_ids

            cpus_per_rank = self.get_cpus_per_rank()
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
                        cid = str(cpu_ids[i + cpus_per_rank * irank] + 52*2)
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
            gpu_hierarchy_type = os.environ["ZE_FLAT_DEVICE_HIERARCHY"]
            selected_gpu_hierarchy_type = "COMPOSITE" if "." in gpu_ids[0] else "FLAT"
            if gpu_hierarchy_type != selected_gpu_hierarchy_type:
                gpu_ids = self._convert_gpu_bindings(gpu_ids)
                    
            envs["ZE_ENABLE_PCI_ID_DEVICE_ORDER"] = "1"
            envs["ZE_AFFINITY_MASK"] = ",".join(map(str, gpu_ids))

        self._envs = envs

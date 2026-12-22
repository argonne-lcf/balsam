import logging
import os
import subprocess
import tempfile
from abc import ABC, abstractmethod
from pathlib import Path
from typing import IO, Dict, List, Optional, Type, Union, cast

import psutil  # type: ignore

from balsam.platform.compute_node import ComputeNode
from balsam.site.launcher import NodeSpec

logger = logging.getLogger(__name__)


class _MockProcess:
    def cpu_affinity(self, cpus: Optional[List[int]] = None) -> None:
        pass


_psutil_process = psutil.Process()
try:
    _psutil_process.cpu_affinity()
except AttributeError:
    _psutil_process = _MockProcess()
    logger.debug("No psutil cpu_affinity support")


class TimeoutExpired(subprocess.TimeoutExpired):
    pass


class AppRun(ABC):
    """
    Balsam-wide Application launch interface
    The API defines the spec of an App invocation and manages
    its lifecycle: start/poll/kill/tail_output, etc...
    """

    # Node class whose cpu_ids describe a full compute node for this launcher.
    # Platform subclasses override this; the base ComputeNode has no cpu_ids.
    compute_node_cls: Type[ComputeNode] = ComputeNode

    def __init__(
        self,
        cmdline: str,
        preamble: Union[None, str, List[str]],
        envs: Dict[str, str],
        cwd: Path,
        outfile_path: Path,
        node_spec: NodeSpec,
        ranks_per_node: int,
        threads_per_rank: int,
        threads_per_core: int,
        launch_params: Dict[str, str],
        gpus_per_rank: int,
    ):
        self._cmdline = cmdline
        self._preamble = preamble
        self._envs = envs
        self._cwd = cwd
        self._outfile_path = outfile_path
        self._node_spec = node_spec
        self._ranks_per_node = ranks_per_node
        self._threads_per_rank = threads_per_rank
        self._threads_per_core = threads_per_core
        self._launch_params = launch_params
        self._gpus_per_rank = gpus_per_rank

    def get_num_ranks(self) -> int:
        return self._ranks_per_node * len(self._node_spec.node_ids)

    def get_cpus_per_rank(self) -> int:
        # Get the list of cpus assigned to the job.  If it is a single node job, that is stored in
        # the NodeSpec object.  If it is a multinode job, the cpu_ids assigned to NodeSpec is empty,
        # so we will assume all cpus on a compute node are available to the job.  The list of cpus is
        # just the list of cpus on the node in that case.
        cpu_ids = self._node_spec.cpu_ids[0]
        cpus_per_node = len(cpu_ids)
        if not cpu_ids:
            cpus_per_node = len(self.compute_node_cls.cpu_ids)

        cpus_per_rank = cpus_per_node // self._ranks_per_node

        # If ranks are oversubscribed to cpus (ranks_per_node > cpus_per_node), set it to a minimum of
        # 1 cpu per rank or the number of cores per rank from the threading settings
        if not cpus_per_rank:
            cpus_per_rank = max(1, int(self._threads_per_rank // self._threads_per_core))
        return cpus_per_rank

    @abstractmethod
    def start(self) -> None:
        pass

    @abstractmethod
    def poll(self) -> Optional[int]:
        pass

    @abstractmethod
    def terminate(self) -> None:
        pass

    @abstractmethod
    def kill(self) -> None:
        pass

    @abstractmethod
    def tail_output(self, nlines: int = 10) -> str:
        pass

    @abstractmethod
    def wait(self, timeout: Optional[float] = None) -> int:
        pass


class FailedStartProcess:
    def poll(self) -> Optional[int]:
        return 12345

    def terminate(self) -> None:
        pass

    def kill(self) -> None:
        pass

    def wait(self, timeout: Optional[float] = None) -> int:
        return 12345


class SubprocessAppRun(AppRun):
    """
    Implements subprocess management for apps launched via Popen
    """

    _preamble_cache: Dict[str, Path] = {}

    def _build_cmdline(self) -> str:
        return ""

    def _build_preamble(self) -> str:
        if not self._preamble:
            return ""
        if isinstance(self._preamble, list):
            return " && ".join(self._preamble) + " && "

        if self._preamble not in self._preamble_cache:
            with tempfile.NamedTemporaryFile(mode="w", delete=False) as fp:
                fp.write(self._preamble)
                fp.flush()
                self._preamble_cache[self._preamble] = Path(fp.name).resolve()
        return f"source {self._preamble_cache[self._preamble]} && "

    # Aurora specific routine necessary to set affinity in _set_envs() for serial mode
    @staticmethod
    def _convert_gpu_bindings(bindings: list[str]) -> list[str]:
        """Convert Aurora GPU bindings between FLAT and COMPOSITE notation."""
        if not bindings:
            return []

        is_composite = ["." in binding for binding in bindings]
        if any(is_composite) and not all(is_composite):
            raise ValueError("Cannot mix FLAT and COMPOSITE bindings")

        if all(is_composite):
            # COMPOSITE gpu.tile -> FLAT tile
            converted = []
            for binding in bindings:
                gpu, tile = map(int, binding.split("."))

                if not 0 <= gpu < 6 or not 0 <= tile < 2:
                    raise ValueError(f"Invalid COMPOSITE binding: {binding}")

                converted.append(str(2 * gpu + tile))

            return converted
        else:
            # FLAT tile -> COMPOSITE gpu.tile
            converted = []
            for binding in bindings:
                tile = int(binding) % 2
                gpu = int(binding) // 2
                converted.append(f"{gpu}.{tile}")
            return converted

    def _set_envs(self) -> None:
        envs = os.environ.copy()
        envs.update(self._envs)
        # Check the assigned GPU ID list from the first compute node:
        gpu_ids = self._node_spec.gpu_ids[0]
        if gpu_ids:
            envs["ZE_ENABLE_PCI_ID_DEVICE_ORDER"] = "1"
            if "ZE_FLAT_DEVICE_HIERARCHY" in envs:
                gpu_hierarchy_type = envs["ZE_FLAT_DEVICE_HIERARCHY"]
                selected_gpu_hierarchy_type = "COMPOSITE" if "." in gpu_ids[0] else "FLAT"
                if gpu_hierarchy_type != selected_gpu_hierarchy_type:
                    gpu_ids = self._convert_gpu_bindings(gpu_ids)
            envs["ZE_AFFINITY_MASK"] = ",".join(map(str, gpu_ids))
            envs["CUDA_DEVICE_ORDER"] = "PCI_BUS_ID"
            envs["CUDA_VISIBLE_DEVICES"] = ",".join(map(str, gpu_ids))
        envs["OMP_NUM_THREADS"] = str(self._threads_per_rank)
        self._envs = envs

    def _open_outfile(self) -> IO[bytes]:
        return open(self._outfile_path, "wb")

    def _pre_popen(self) -> None:
        pass

    def _post_popen(self) -> None:
        pass

    def start(self) -> None:
        self._set_envs()
        cmdline = self._build_preamble() + self._build_cmdline()
        logger.info(f"{self.__class__.__name__} Popen: {cmdline}")
        log_envs = ["OMP_NUM_THREADS", "OMP_PLACES", "OMP_PROC_BIND"]
        for k in log_envs:
            if k in self._envs.keys():
                logger.info(f"{self.__class__.__name__} envs: {k}={self._envs[k]}")
        self._outfile = self._open_outfile()
        self._pre_popen()

        try:
            self._process = subprocess.Popen(
                cmdline,
                shell=True,
                executable="/bin/bash",
                stdout=self._outfile,
                stderr=subprocess.STDOUT,
                stdin=subprocess.DEVNULL,
                env=self._envs,
                cwd=self._cwd,
            )
        except Exception as e:
            logger.error(f"Popen failed: {e}")
            self._process = cast("subprocess.Popen[bytes]", FailedStartProcess())
        self._post_popen()

    def poll(self) -> Optional[int]:
        returncode = self._process.poll()
        if returncode is not None:
            self._outfile.close()
        return returncode

    def terminate(self) -> None:
        return self._process.terminate()

    def kill(self) -> None:
        self._process.kill()
        self._outfile.close()
        self._process.poll()

    def wait(self, timeout: Optional[float] = None) -> int:
        try:
            retcode = self._process.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            cmdline = self._build_preamble() + self._build_cmdline()
            assert timeout is not None
            raise TimeoutExpired(cmd=cmdline, timeout=timeout)
        else:
            self._outfile.close()
            return retcode

    def tail_output(self, nlines: int = 10) -> str:
        return subprocess.check_output(
            ["tail", "-n", str(nlines), self._outfile_path],
            encoding="utf-8",
        )


class LocalAppRun(SubprocessAppRun):
    def _build_cmdline(self) -> str:
        return self._cmdline

    def _pre_popen(self) -> None:
        cpu_ids = self._node_spec.cpu_ids[0]
        if cpu_ids:
            _psutil_process.cpu_affinity(cpu_ids)

    def _post_popen(self) -> None:
        _psutil_process.cpu_affinity([])

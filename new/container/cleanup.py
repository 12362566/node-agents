"""清理：回收隔离环境及其子进程"""
import os
import shutil
import signal
import subprocess


class Cleanup:
    """结束容器内启动的进程，并回收它的子进程。"""

    @staticmethod
    def terminate(process: subprocess.Popen[str], timeout: float = 5.0) -> None:
        """结束一个进程。"""
        if process.poll() is not None:
            return
        process.terminate()
        try:
            process.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=timeout)

    @staticmethod
    def kill_process_group(pid: int) -> None:
        """强制结束一个进程，以及同一进程组里的所有进程。"""
        try:
            os.killpg(pid, signal.SIGKILL)
        except ProcessLookupError:
            pass

    @staticmethod
    def remove_dir(path: str) -> None:
        """删除一个目录及其内容。"""
        shutil.rmtree(path, ignore_errors=False)

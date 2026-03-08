from typing import TYPE_CHECKING, Optional, Any
import uuid

if TYPE_CHECKING:
    from job_hive import Job
    from job_hive.queue import RedisQueue


class Pipeline:
    """
    Represents a pipeline of jobs in the job hive.
    Jobs are executed sequentially, with each job receiving
    the result of the previous job as input.
    """

    def __init__(self, *args: 'Job') -> None:
        self._jobs = list(args)
        self._locked = False
        self._pipeline_id: Optional[str] = None

    def add_task(self, job: 'Job'):
        """
        Adds a job to the pipeline.
        """
        if self._locked:
            raise RuntimeError("Pipeline cannot be modified after commit")
        self._jobs.append(job)

    @property
    def jobs(self):
        return self._jobs

    @property
    def lock(self):
        return self._locked

    @property
    def pipeline_id(self) -> Optional[str]:
        return self._pipeline_id

    @pipeline_id.setter
    def pipeline_id(self, value: str):
        if self._pipeline_id is not None:
            raise RuntimeError("Pipeline ID can only be set once")
        self._pipeline_id = value

    def __enter__(self):
        if self._locked:
            raise RuntimeError("Pipeline cannot reuse commit")
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        if exc_type is not None:
            raise RuntimeError("Pipeline commit failed") from exc_val
        self._locked = True

    def __len__(self):
        return len(self._jobs)

    def __repr__(self):
        return f"Pipeline(jobs={self._jobs})"

    def get_last_job(self) -> Optional['Job']:
        """
        Get the last job in the pipeline.
        """
        if not self._jobs:
            return None
        return self._jobs[-1]


import time
import traceback
import uuid
from concurrent.futures import ProcessPoolExecutor
from functools import wraps
from typing import TYPE_CHECKING, Optional, Any

from job_hive.core import Status
from job_hive.job import Job
from job_hive.logger import LiveLogger
from job_hive.utils import get_now

if TYPE_CHECKING:
    from job_hive.queue import RedisQueue
    from job_hive import Group
    from job_hive import Pipeline


class HiveWork:
    def __init__(self, queue: 'RedisQueue'):
        self.logger: Optional[LiveLogger] = None
        self._queue = queue
        self._process_pool: Optional[ProcessPoolExecutor] = None

    def push(self, func, *args, **kwargs) -> str:
        job = Job(func, *args, **kwargs)
        self._queue.enqueue(job)
        return job.job_id

    def pop(self) -> Optional['Job']:
        return self._queue.dequeue()

    def work(self, prefetching: int = 1, waiting: int = 3, concurrent: int = 1, result_ttl: int = 24 * 60 * 60):
        self.logger = LiveLogger()
        self.logger.info(r"""
   $$$$$\  $$$$$$\  $$$$$$$\          $$\   $$\ $$$$$$\ $$\    $$\ $$$$$$$$\ 
   \__$$ |$$  __$$\ $$  __$$\         $$ |  $$ |\_$$  _|$$ |   $$ |$$  _____|
      $$ |$$ /  $$ |$$ |  $$ |        $$ |  $$ |  $$ |  $$ |   $$ |$$ |      
      $$ |$$ |  $$ |$$$$$$$\ |$$$$$$\ $$$$$$$$ |  $$ |  \$$\  $$  |$$$$$\    
$$\   $$ |$$ |  $$ |$$  __$$\ \______|$$  __$$ |  $$ |   \$$\$$  / $$  __|   
$$ |  $$ |$$ |  $$ |$$ |  $$ |        $$ |  $$ |  $$ |    \$$$  /  $$ |      
\$$$$$$  | $$$$$$  |$$$$$$$  |        $$ |  $$ |$$$$$$\    \$  /   $$$$$$$$\ 
 \______/  \______/ \_______/         \__|  \__|\______|    \_/    \________|

prefetching: {}
waiting: {}
concurrent: {}
result ttl: {}
Started work...
""".format(prefetching, waiting, concurrent, result_ttl))
        self._process_pool = ProcessPoolExecutor(max_workers=concurrent)
        run_jobs = {}
        while True:
            if len(run_jobs) >= prefetching:
                flush_jobs = {}
                for job_id, (future, job) in run_jobs.items():
                    if not future.done():
                        flush_jobs[job_id] = (future, job)
                        continue
                    job.query["ended_at"] = get_now()
                    try:
                        result = future.result()
                        job.query["result"] = result
                        job.query["status"] = Status.SUCCESS.value
                        self.logger.info(f"Successes job: {job.job_id}")
                        self._queue.ttl(job.job_id, result_ttl)
                        
                        if job.is_pipeline_job():
                            # 处理下一个任务
                            next_job_id = job.pipeline_info.get("next_job_id")
                            if next_job_id:
                                next_job = self.get_job(next_job_id)
                                if next_job:
                                    # 设置前一个任务的结果
                                    next_job.set_prev_result(result)
                                    # 更新 next_job 在 Redis 中的状态，包含前一个任务的结果
                                    self._queue.update_status(next_job)
                                    # 将下一个任务入队
                                    self._queue.enqueue(next_job)
                                    self.logger.info(f"Enqueuing next job in pipeline: {next_job.job_id}")
                    except Exception as e:
                        error_message = "{}\n{}".format(e, traceback.format_exc())
                        job.query["error"] = error_message
                        job.query["status"] = Status.FAILURE.value
                        self.logger.error(f"Failures job: {job.job_id}")
                        self.logger.error(f"Error details: {error_message}")
                    finally:
                        self._queue.update_status(job)
                run_jobs = flush_jobs
            else:
                job = self.pop()
                if job is None:
                    time.sleep(waiting)
                    continue
                self.logger.info(f"Started job: {job.job_id}")
                future = self._process_pool.submit(job)
                run_jobs[job.job_id] = (future, job)
                self._queue.update_status(job)

    def get_job(self, job_id: str) -> Optional['Job']:
        return self._queue.get_job(job_id)

    def wait(self, job_id: str) -> Optional['Job']:
        while True:
            job: Job = self.get_job(job_id)
            if job is None: return None
            if job.status in (Status.SUCCESS, Status.FAILURE):
                return job
            time.sleep(5)

    def task(self):
        def decorator(func):
            @wraps(func)
            def wrapper(*args, **kwargs) -> str:
                return self.push(func, *args, **kwargs)

            return wrapper

        return decorator

    def delay_task(self):
        def decorator(func):
            @wraps(func)
            def wrapper(*args, **kwargs) -> 'Job':
                job = Job(func, *args, **kwargs)
                return job

            return wrapper

        return decorator

    def group_commit(self, group: 'Group'):
        """
        Commit a group of jobs to the queue.
        """
        with group:
            self._queue.enqueue(*group.jobs)
        return group

    def pipeline_commit(self, pipeline: 'Pipeline'):
        """
        Commit a pipeline of jobs to the queue.
        Jobs will be executed sequentially, with each job receiving
        the result of the previous job as input.
        """
        with pipeline:
            if not pipeline.jobs:
                return pipeline
            
            pipeline_id = str(uuid.uuid4())
            pipeline.pipeline_id = pipeline_id
            
            job_ids = [job.job_id for job in pipeline.jobs]
            for idx, job in enumerate(pipeline.jobs):
                job.pipeline_info = {
                    "pipeline_id": pipeline_id,
                    "job_index": idx,
                    "total_jobs": len(pipeline.jobs),
                    "next_job_id": job_ids[idx + 1] if idx + 1 < len(job_ids) else None
                }
            
            # 存储所有任务到 Redis
            for job in pipeline.jobs:
                job.query['created_at'] = job.created_at
                self._queue.conn.hset(
                    name=f"hive:job:{job.job_id}",
                    mapping=job.dumps()
                )
            
            # 只将第一个任务入队
            self._queue.conn.rpush(
                self._queue._queue_name,
                pipeline.jobs[0].job_id
            )
            
            # 缓存最后一个任务 ID，用于快速查找
            pipeline_key = f"hive:pipeline:{pipeline_id}"
            self._queue.conn.set(pipeline_key, pipeline.jobs[-1].job_id)
        
        return pipeline

    def wait_pipeline(self, pipeline_id: str) -> Optional[Any]:
        """
        Wait for a pipeline to complete and return the result of the last job.
        """
        # 从管道元数据中获取最后一个任务 ID
        pipeline_key = f"hive:pipeline:{pipeline_id}"
        last_job_id = self._queue.conn.get(pipeline_key)
        
        if not last_job_id:
            return None
        
        last_job = self.get_job(last_job_id.decode())
        if not last_job:
            return None
        
        # 等待最后一个任务完成
        while last_job.status not in (Status.SUCCESS, Status.FAILURE):
            time.sleep(5)
            last_job = self.get_job(last_job.job_id)
            if not last_job:
                return None
        
        if last_job.status == Status.SUCCESS:
            return last_job.result
        else:
            raise RuntimeError(f"Pipeline failed with error: {last_job.error}")

    def __len__(self) -> int:
        return self._queue.size

    def __exit__(self, exc_type, exc_val, exc_tb):
        if self._process_pool is None:
            return
        self._process_pool.shutdown()

    def __enter__(self):
        return self

    def __del__(self):
        if self._process_pool is None:
            return
        self._process_pool.shutdown()

    def __repr__(self):
        return f"<HiveWork queue={self._queue}>"

import sys
import os

# 添加项目根目录到 Python 路径
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

from job_hive.queue import RedisQueue
from job_hive import HiveWork, Job
from job_hive import Pipeline
import time

# 测试不同类型的结果
test_cases = [
    {"input": 5, "expected": 144, "description": "整数运算"},
    {"input": 2.5, "expected": ((2.5 + 1) * 2) ** 2, "description": "浮点数运算"},
    {"input": "hello", "expected": len(("hello" + "1") * 2) ** 2, "description": "字符串运算"}
]

# 确保使用本地 Redis
work = HiveWork(queue=RedisQueue(name="test_pipeline", host='localhost'))


@work.delay_task()
def step1(x):
    print(f"Step 1: {x}")
    if isinstance(x, str):
        return x + "1"
    return x + 1


@work.delay_task()
def step2(x):
    print(f"Step 2: {x}")
    if isinstance(x, str):
        return x * 2
    return x * 2


@work.delay_task()
def step3(x):
    print(f"Step 3: {x}")
    if isinstance(x, str):
        return len(x) ** 2
    return x ** 2

# 全局 run_worker 函数，避免 Windows 上的 multiprocessing 问题
worker_thread = None

def run_worker():
    work.work(prefetching=1, waiting=1, concurrent=1, result_ttl=60)


def test_pipeline(input_value, expected_result, description):
    print(f"\nTesting {description}...")
    print(f"Input: {input_value}")
    print(f"Expected: {expected_result}")
    
    # 创建 Pipeline
    pipeline = Pipeline(
        step1(input_value),
        step2(),
        step3()
    )
    
    # 提交 Pipeline
    committed_pipeline = work.pipeline_commit(pipeline)
    print(f"Committed pipeline with ID: {committed_pipeline.pipeline_id}")
    
    # 运行 worker 一段时间
    print("Running worker...")
    
    # 确保只启动一个 worker 线程
    global worker_thread
    if worker_thread is None or not worker_thread.is_alive():
        import threading
        worker_thread = threading.Thread(target=run_worker)
        worker_thread.daemon = True
        worker_thread.start()
    
    # 等待 pipeline 完成
    print("Waiting for pipeline to complete...")
    try:
        result = work.wait_pipeline(committed_pipeline.pipeline_id)
        print(f"Actual result: {result}")
        
        # 验证结果
        if result == expected_result:
            print(f"✅ Test PASSED: {description}")
            return True
        else:
            print(f"❌ Test FAILED: {description}")
            print(f"Expected: {expected_result}, Got: {result}")
            return False
    except Exception as e:
        print(f"❌ Test ERROR: {description}")
        print(f"Error: {e}")
        return False


if __name__ == '__main__':
    print("Testing Pipeline functionality...")
    
    # 运行所有测试用例
    results = []
    for test_case in test_cases:
        result = test_pipeline(
            test_case["input"],
            test_case["expected"],
            test_case["description"]
        )
        results.append(result)
    
    # 统计测试结果
    passed = sum(results)
    total = len(results)
    
    print(f"\nTest Summary: {passed}/{total} tests passed")
    
    if passed == total:
        print("✅ All tests passed! Pipeline functionality is working correctly.")
    else:
        print("❌ Some tests failed. Please check the implementation.")
    
    # 等待一段时间让 worker 清理
    time.sleep(2)
    print("\nTest completed.")

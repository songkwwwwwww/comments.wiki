# AlpaSim 시뮬레이션 실행 메커니즘 심층 분석 (Worker, Job, Capacity)

이 문서는 AlpaSim Runtime이 시뮬레이션을 실행할 때 내부적으로 **Worker**, **Job**, **Capacity** 개념을 어떻게 활용하며, 시작 시 어떻게 마이크로서비스들과 연결되는지 설명합니다.

## 1. 핵심 개념 (Core Concepts)

시뮬레이션이 "어떻게 도는지" 이해하기 위해 필요한 3가지 핵심 요소입니다.

### 1.1. Job (할 일)
*   **무엇을**: 특정 시나리오(`ScenarioConfig`)를 특정 시드(`seed`)로 실행하는 단위입니다.
*   **형태**: `RolloutJob`이라는 객체로 포장되어 Queue에 쌓입니다.

### 1.2. Worker (일꾼)
*   **누가**: 실제로 시뮬레이션을 돌리는 프로세스입니다.
*   **구조**: 메인 프로세스가 `nr_workers` 만큼의 Worker 프로세스를 생성합니다.
*   **역할**: Queue에서 Job을 꺼내와서 처리합니다. 하나의 Worker는 내부적으로 비동기(AsyncIO)를 통해 **여러 Job을 동시에 처리**할 수 있습니다.

### 1.3. Service Capacity (처리 용량)
*   **얼마나**: 각 서비스(Driver, Traffic 등)가 동시에 몇 개의 시뮬레이션을 감당할 수 있는지 나타냅니다.
*   **공식**: `Total Capacity = (GPU 수) × (컨테이너 당 레플리카) × (레플리카 당 동시 처리 수)`
*   **배분**: 전체 서비스 용량(Total Capacity)은 N개의 Worker들에게 동등하게 분배됩니다.
    *   예: Traffic Service의 전체 용량이 100이고 Worker가 10명이면, 각 Worker는 "나 한번에 Traffic 관련 시뮬레이션 10개까지 돌릴 수 있어"라고 알게 됩니다. 이것이 곧 Worker의 **Concurrent Slot**이 됩니다.

### 1.4. Queue (대기열 & 통신 채널)
*   **역할**: 메인 프로세스(Producer)와 Worker 프로세스(Consumer) 사이를 연결하는 파이프라인입니다.
*   **종류**:
    *   `Job Queue`: 할 일(Job)이 쌓이는 곳입니다. Worker들은 이곳에서 경쟁적으로 일감을 가져갑니다 (Load Balancing).
    *   `Result Queue`: 완료된 결과(Result)가 쌓이는 곳입니다. 메인 프로세스가 이곳에서 결과를 수거합니다.
*   **특징**: `multiprocessing.Queue`를 사용하여 프로세스 간 안전하게 데이터를 주고받으며, 작업을 쌓아두는 **버퍼(Buffer)** 역할을 하여 생산 속도와 처리 속도의 차이를 완충합니다.

### 1.5. 온보딩 핵심 개념 (Concepts for Onboarding)
처음 프로젝트를 접하는 분들이 알아두면 좋은 개념들입니다.

*   **MSA (Microservices Architecture)**:
    *   AlpaSim은 하나의 거대한 프로그램이 아니라, Driver, Traffic, Sensorsim 등 여러 **독립된 서비스들이 gRPC로 통신**하며 동작합니다.
    *   이유: 각 서비스의 배포(Deployment)와 확장(Scaling)을 독립적으로 하기 위함입니다. (예: Traffic Sim만 무거운 경우 Traffic Replicas만 늘림)
*   **Determinism (결정론적 실행)**:
    *   같은 시나리오와 같은 `seed`를 주면, **언제 어디서 실행하든 100% 동일한 결과**가 나와야 합니다.
    *   이를 위해 `random_seed`가 Job 생성 시점부터 각 서비스 Session에까지 전파됩니다.
*   **Lock-step Simulation**:
    *   Worker는 비동기(Async)로 동작하지만, 시뮬레이션 시간 자체는 **동기식(Synchronous)**으로 흐릅니다.
    *   모든 서비스(Driver, Traffic 등)가 현재 타임스텝의 계산을 끝내고 응답을 줘야만 다음 타임스텝으로 넘어갑니다. (Time warp 없음)



---

## 2. 시뮬레이션 시작 워크스루 (Simulation Startup Walkthrough)

사용자가 `alpasim_wizard` 명령어로 시뮬레이션을 시작했을 때 내부적으로 일어나는 일을 시간 순서대로 따라가 봅니다.

### Step 1: 계획 수립 (Capacity Calculation & Job Creation)
Runtime(메인 프로세스)이 가장 먼저 하는 일은 "우리가 가진 자원(Service)이 얼마나 되고, 할 일(Job)이 총 몇 개지?"를 파악하는 것입니다.

    *   **Config 로드**: `local_oss.yaml` 같은 설정 파일을 읽어 파싱합니다.
    *   **Artifact 발견**: `usdz_glob` 경로를 통해 시뮬레이션에 필요한 3D 에셋(USDZ)과 맵 파일들을 미리 찾아서 인덱싱합니다 (`Artifact.discover_from_glob`).
    *   **Allocation 계산**:
        *   각 서비스 별로 **총 슬롯 수**(`addresses * n_concurrent_rollouts`)를 계산합니다.
        *   이 슬롯들을 실행할 **Worker들에게 나누어 줍니다**. 이를 통해 각 Worker가 사용할 서비스 주소와 동시접속 수가 결정됩니다.


    ```python
    # worker/allocation.py
    def compute_instance_allocation(addresses, n_concurrent, worker_id, num_workers):
        total_instances = len(addresses) * n_concurrent
        base = total_instances // num_workers
        # ... 각 Worker에게 공평하게 인스턴스(슬롯)를 분배 ...
        return allocation  # { "address_A": 4, "address_B": 2 } 
    ```

4.  **Job 큐잉 (Producer)**:
    수행해야 할 모든 시나리오를 `RolloutJob`으로 변화하여 `job_queue`에 밀어 넣습니다 (`Enqueue`).
    이때 큐는 **버퍼** 역할을 하므로, Worker가 아직 준비되지 않았더라도 메인 프로세스는 멈추지 않고 계속 Job을 쌓을 수 있습니다.


### Step 2: 일꾼 투입 (Worker Spawning)
계획이 섰으니 실제 일을 할 Worker 프로세스들을 실행합니다.

1.  메인 프로세스가 `multiprocessing.Process`를 통해 Worker들을 생성합니다.
2.  각 Worker는 태어날 때 **자신만의 할당표(`ServiceAllocations`)**를 건네받습니다.
3.  Worker는 할당표를 보고 "아, 나는 최대 4개의 시뮬레이션을 동시에 돌릴 수 있구나"라고 인지합니다. (`dispatcher.get_pool_capacity()`)

### Step 3: 자원 연결 (Dispatcher Initialization)
Worker 프로세스가 시작되면 가장 먼저 **Dispatcher**를 초기화합니다.

1.  Dispatcher는 할당받은 주소로 각 마이크로서비스(Driver, Traffic, Physics 등)에 **gRPC 연결**을 맺습니다.
2.  이 연결들은 `ServicePool`이라는 비커(Pool)에 담겨 관리됩니다.

    ```python
    # services/service_pool.py
    class ServicePool:
        def __init__(self, services):
            self.queue = Queue()
            # 생성된 연결(Service Client)들을 큐에 미리 채워둡니다.
            for service in services:
                self.queue.put_nowait(service)
    ```

### Step 4: 시뮬레이션 수행 (The Loop)
이제부터 Worker는 지칠 때까지(Queue가 빌 때까지) 일을 합니다.

1.  **Job 획득**: `job_queue`에서 `RolloutJob` 하나를 꺼냅니다.
2.  **비동기 병렬 처리**: Worker는 하나의 Job만 처리하는 게 아니라, `TaskGroup`을 이용해 **Capacity만큼의 Job을 동시에 처리**합니다.

    ```python
    # worker/main.py
    async def run_worker_loop(...):
        max_concurrent = dispatcher.get_pool_capacity()
        
        # Capacity 개수만큼 비동기 컨슈머(일꾼)를 생성합니다.
        async with asyncio.TaskGroup() as tg:
            for _ in range(max_concurrent):
                tg.create_task(job_consumer())
    ```

3.  **자원 대여 및 Rollout 준비**: 
    각 소비자는 다음 과정을 거쳐 실행 준비를 마칩니다.
    1.  **UnboundRollout 생성** (CPU 작업): 서비스 없이도 할 수 있는 계산(궤적 보간, AABB 계산 등)을 먼저 수행하여 `UnboundRollout` 객체를 만듭니다. 이는 빠른 에러 검출을 위함입니다.
    2.  **Service Acquire**: `ServicePool`에서 Driver, Traffic 등 필요한 서비스 클라이언트를 모두 빌립니다.
    3.  **Binding**: `UnboundRollout`에 서비스들을 주입하여 `BoundRollout`을 생성합니다.
    4.  **Session Start**: `BoundRollout.run()` 내에서 각 서비스(Driver, Traffic)에 `start_session` RPC를 보내 시뮬레이션 세션을 시작합니다. (`AsyncExitStack`으로 자원 관리)

4.  **시뮬레이션 완료 및 반납**:
    *   시뮬레이션(`BoundRollout.run()`)이 끝나면 빌렸던 서비스 클라이언트들을 다시 Pool에 반납합니다.
    *   결과(`JobResult`)를 `result_queue`에 넣습니다 (`Enqueue`). 메인 프로세스는 이 큐를 통해 비동기적으로 결과를 수집합니다.


### Step 5: 루프 심층 분석 (Loop Sequence Detail)
Worker가 `_loop()`를 돌 때, 매 타임스텝마다 다음과 같은 순서로 서비스들이 호출됩니다. (동기식 순차 실행)

1.  **Sensorsim (Render)**:
    *   **Method**: `sensorsim.render` (or `aggregated_render`)
    *   **Input**:
        *   `ego_trajectory`: Ego 차량의 현재 궤적.
        *   `traffic_trajectories`: 주변 차량들의 현재 궤적.
        *   `camera`: 렌더링할 카메라 설정 (`RuntimeCamera`).
    *   **Output**: `Image` (bytes). 렌더링된 이미지 데이터입니다.
    *   **Action**: 생성된 이미지는 `driver.submit_image`를 통해 Driver에게 즉시 전송됩니다.

2.  **Driver (Plan)**:
    *   **Method**: `driver.drive`
    *   **Input**:
        *   `time_now_us`: 현재 시뮬레이션 시간.
        *   `renderer_data`: Sensorsim에서 받은 이미지/메타데이터 (`bytes` or `None`).
    *   **Output**: `drive_trajectory_noisy` (`Trajectory`). Driver가 계산한 "계획된 주행 경로"입니다. (노이즈 포함 가능)

3.  **Controller (Control & Vehicle Model)**:
    *   **Method**: `controller.run_controller_and_vehicle`
    *   **Input**:
        *   `now_us`, `future_us`: 현재 및 다음 타임스텝 시간.
        *   `pose_local_to_rig`: 현재 Ego 위치 (`QVec`).
        *   `rig_reference_trajectory_in_rig`: Driver가 준 목표 궤적 (Rig 좌표계로 변환됨).
        *   `rig_linear/angular_velocity_in_rig`: 현재 차량 속도/각속도.
    *   **Output**: `PropagatedPoses` (Class). 다음 스텝의 예상 Ego 위치(`pose_local_to_rig`)와 동역학 상태(`dynamic_state_estimated`)를 포함합니다.

4.  **Physics (Ego Constraint)**:
    *   **Method**: `physics.apply_physics_to_ego_pose`
    *   **Input**: `pose_local_to_rig_unconstrained` (Controller가 계산한 예상 위치).
    *   **Output**: `ego_ds_pose_future` (`QVec`). 지면 충돌 등을 고려하여 보정된 최종 Ego 위치입니다.

5.  **Traffic (Simulate)**:
    *   **Method**: `trafficsim.simulate_traffic`
    *   **Input**:
        *   `ego_aabb_pose_future`: Ego의 다음 스텝 확정 위치 (AABB 좌표계).
    *   **Output**: `traffic_response`. 주변 Traffic Agent들의 다음 스텝 행동/위치 정보입니다.

6.  **Physics (Traffic Constraint)**:
    *   **Method**: `physics.apply_physics_traffic_poses`
    *   **Input**: `traffic_response` (Traffic Sim 결과).
    *   **Output**: `traffic_poses_future` (`dict[str, QVec]`). 지면 높이에 맞춰 보정된 각 Traffic Agent들의 최종 위치입니다.

7.  **State Update**:
    *   **Action**: `ego_ds_pose_future`와 `traffic_poses_future`를 각각 `ego_trajectory`와 `traffic_objs`에 업데이트(`update_absolute`)하고, `log_writer`를 통해 ASL 파일에 기록합니다.




---

## 3. Q&A: 심화 질문 (Deep Dive)

**Q1. Worker가 여러 개의 Job을 동시에 비동기적으로 처리하는게 맞나요?**
**네, 맞습니다.**
단순히 "하나 끝나면 다음 하나"가 아니라, Worker 내부의 `run_worker_loop` 함수에서 `asyncio.TaskGroup`을 사용하여 `max_concurrent` 개수만큼의 **`job_consumer` 코루틴(Coroutine)**을 띄웁니다.
이 코루틴들은 시뮬레이션 중 Driver나 Traffic의 응답을 기다리는(IO Waiting) 동안, 멈추지 않고 다른 시뮬레이션의 처리를 진행합니다. 이를 통해 GPU와 CPU 자원을 효율적으로 사용합니다.

```python
# worker/main.py (Simplified)
async with asyncio.TaskGroup() as tg:
    # Worker 하나 안에서 여러 개의 시뮬레이션이 '동시에' 돌아갑니다.
    for _ in range(max_concurrent):
        tg.create_task(job_consumer())
```

**Q2. 특정 Service의 Total capacity를 Worker별로 나누어 가지는건가요?**
**그렇습니다.**
`worker/allocation.py`의 `compute_worker_allocations` 함수가 이 역할을 합니다.
전체 시스템의 총 가용 용량(Total Capacity)을 Worker 수로 N등분하여 나누어줍니다. 이렇게 함으로써 Worker들 간에 자원 경쟁(Contention)이나 락(Lock) 없이 독립적으로 자기 몫의 자원만 사용하여 최대 효율을 낼 수 있습니다.

**Q3. 특정 시뮬레이션의 시작과 끝을 담당하는 것은 개별 Worker인가요?**
**정확히는 Worker 내부의 'Consumer Task'입니다.**
Job 큐에서 Job을 꺼내오는 것(시작)부터, 시뮬레이션을 다 돌리고 `JobResult`를 만들어 결과 큐에 넣는 것(끝)까지 Worker 내부의 로직이 담당합니다. 메인 프로세스는 단지 처음에 Job을 다 던져놓고(Enqueue), 나중에 결과만 수집(Dequeue)합니다.

**Q4. ServicePool로부터 자원을 할당받는 과정이 어떻게 되나요?**
**Dispatcher가 'Atomic Acquisition(원자적 획득)' 방식을 통해 수행합니다.**

단순히 하나씩 빌리는 것이 아니라, `acquire_all_services`라는 Context Manager를 통해 **필요한 5개 서비스(Driver, Sensor, Physics, Traffic, Controller)를 모두 확보하거나, 아니면 아예 확보하지 않는 방식**으로 동작합니다. 이는 교착 상태(Deadlock)나 부분 할당(Partial Allocation)을 방지하기 위함입니다.

만약 특정 서비스(예: GPU가 필요한 Sensorsim)의 Pool이 비어있다면, `pool.get()`에서 대기하게 되고, 모든 자원이 준비될 때까지 시뮬레이션은 시작되지 않습니다.

```python
# dispatcher.py (Actual Implementation)
@asynccontextmanager
async def acquire_all_services(self) -> AsyncIterator[dict[str, Any]]:
    # ... (생략) ...
    try:
        # 1. 순차적으로 모든 풀에서 서비스를 하나씩 꺼냅니다.
        #    만약 하나라도 부족하면 여기서 대기(Wait)합니다.
        for name, pool in pools:
            services[name] = await pool.get()
        yield services
        
    finally:
        # 2. 작업이 끝나거나(성공), 중간에 에러가 나면(실패)
        #    획득했던 모든 자원을 즉시 반납합니다.
        for name, pool in pools:
            service = services.get(name)
            if service is not None:
                await pool.put_back(service)
```

**Q5. Pool에서 받은 서비스를 실제로 어떻게 사용하나요?**
**'세션(Session)' 단위로 컨텍스트를 열어서 사용합니다.**
서비스를 연결(Connection)하는 것과, 시뮬레이션 세션을 시작(Session)하는 것은 다릅니다.
`BoundRollout.run` 함수 내에서 `AsyncExitStack`을 사용하여 획득한 서비스들의 세션을 안전하게 열고 닫습니다.
이렇게 하면 시뮬레이션 중에 에러가 나더라도 각 서비스의 `cleanup_session`이 자동으로 호출되어 좀비 프로세스가 남는 것을 방지합니다.

```python
# loop.py
async def run(self):
    async with contextlib.AsyncExitStack() as async_stack:
        # 1. 획득한 각 서비스(Sensor, Physics, Controller)에 대해 세션을 엽니다.
        for service in [self.sensorsim, self.physics, self.controller]:
            await async_stack.enter_async_context(
                service.session(uuid=self.uuid, ...)
            )
        # 2. Driver와 Traffic도 별도 파라미터와 함께 세션을 엽니다.
        await async_stack.enter_async_context(
            self.driver.session(uuid=self.uuid, ...)
        )
        # 3. 모든 세션이 준비되면 루프를 돕니다.
        await self._loop()
    # 4. 종료 시 자동으로 세션 Close
```

**Q6. 여러 Worker가 하나의 Job Queue를 공유하는데, 종료 신호(Sentinel)는 어떻게 각자 하나씩 가져가나요?**
**Sentinel을 "재사용(Put Back)"하기 때문입니다. 개수보다는 이 메커니즘이 핵심입니다.**

사용자가 우려하는 상황: *"Worker A의 consumer들이 Sentinel 3개를 다 가져가버리면, Worker B는 못 받는 거 아닐까요?"*
**걱정하지 않으셔도 됩니다.** Worker는 Sentinel을 꺼내는 즉시 **도로 큐에 집어넣습니다 (`put_back`).**

1.  Worker A의 Consumer가 Sentinel을 꺼냅니다. -> `shutdown_event` 발동 (Worker A 퇴근 준비).
2.  꺼낸 Sentinel을 **즉시 큐에 다시 넣습니다.**
3.  따라서 큐에는 항상 Sentinel이 유지되며, 다른 Worker(또는 다른 Consumer)가 이를 집어갈 수 있게 됩니다.
4.  메인 프로세스가 Worker 수만큼(N개) 넣는 이유는, N개의 Worker가 동시에 종료 신호를 인지하여 **더 빠르게 종료**되게 하기 위함입니다. (하나만 있어도 이론상 순차적으로 다 종료되긴 합니다)

```python
# worker/main.py
async def job_consumer():
    if isinstance(job, _ShutdownSentinel):
        # 받자마자 다시 큐에 넣어서 다른 일꾼에게 양보합니다.
        # (내가 가져가서 없애버리는게 아님!)
        job_queue.put(job)
        
        shutdown_event.set()
        break
```

---

## 4. 아키텍처 다이어그램 (Architecture Diagram)

### 4.1. 시스템 구조도 (System Structure)
Runtime(Main)에서 Worker로 Job이 전달되고, 여러 Worker가 병렬로 Job을 처리하며 각자의 Pool을 통해 Service와 연결되는 전체 구조입니다.

```text
+-------------------+
| Runtime (Main)    |
| - Config Loading  |
| - Job Generation  |
+-------------------+
        |
        | (Enqueue Jobs)
        v
    [Job Queue]
        |
        +-------------------------+-------------------------+
        |                         |                         |
        v                         v                         v
+----------------+        +----------------+        +----------------+
| Worker 1       |        | Worker 2       |        | Worker N       |
| [Loop / Pool]  |        | [Loop / Pool]  |  ...   | [Loop / Pool]  |
+----------------+        +----------------+        +----------------+
        |                         |                         |
        | (Acquire)               | (Acquire)               | (Acquire)
        v                         v                         v
+----------------+        +----------------+        +----------------+
| Service Slot A |        | Service Slot B |        | Service Slot C |
+----------------+        +----------------+        +----------------+
        |                         |                         |
        v                         v                         v
  +---------------------------------------------------------+
  |              Microservices (gRPC Endpoints)             |
  |  [Driver]   [Sensorsim]   [Traffic]   [Physics]   ...   |
  +---------------------------------------------------------+
```

### 4.2. 실행 시퀀스 (Execution Sequence)
Worker 내부 루프(`_loop`)에서의 시간 순서에 따른 서비스 호출 흐름입니다.

```text
+--------+       +-----------+       +--------+       +------------+       +---------+       +---------+
| Worker |       | Sensorsim |       | Driver |       | Controller |       | Physics |       | Traffic |
+--------+       +-----------+       +--------+       +------------+       +---------+       +---------+
    |                  |                  |                  |                  |                 |
    | --- Render ----> |                  |                  |                  |                 |
    | <---- Image ---- |                  |                  |                  |                 |
    | --- Submit Img -------------------> |                  |                  |                 |
    |                  |                  |                  |                  |                 |
    | -------------------- Drive(Time, Image) -------------> |                  |                 |
    | <------------------- Trajectory ---------------------- |                  |                 |
    |                  |                  |                  |                  |                 |
    | --------------------------------------- Run(Traj) ---> |                  |                 |
    | <-------------------------------------- Ego Pose ----- |                  |                 |
    |                  |                  |                  |                  |                 |
    | ---------------------------------------------------------- Apply(Ego) --> |                 |
    | <--------------------------------------------------------- Corrected ---- |                 |
    |                  |                  |                  |                  |                 |
    | ---------------------------------------------------------------------------- Simulate --> |
    | <--------------------------------------------------------------------------- Trf Poses -- |
    |                  |                  |                  |                  |                 |
    | ---------------------------------------------------------- Apply(Trf) --> |                 |
    | <--------------------------------------------------------- Corrected ---- |                 |
    |                  |                  |                  |                  |                 |
 [Update]              |                  |                  |                  |                 |
    |                  |                  |                  |                  |                 |
```

### 4.3. 서비스 풀 동작 (Service Pool Mechanism)
Worker가 시뮬레이션을 위해 Service Pool에서 자원(Client)을 빌리고 반납하는 과정입니다.

```text
       [Worker Job Task]
              |
      1. Acquire (get)
              |
              v
    +--------------------+  <-- (Internal Queue)
    |    ServicePool     |  [ Client 1 | Client 2 | ... ]
    +--------------------+
     (Count = Capacity)
              |
      (If Empty: WAIT)
      (If Ready: POP)
              |
              v
    +--------------------+ 
    |   Active Client    |  ---> 2. Use (gRPC Call) ---> [Remote Service]
    +--------------------+
              |
      3. Release (put)
              |
              v
    +--------------------+
    |    ServicePool     |  <-- Push back
    +--------------------+
```

### 4.4. 서비스 풀과 시뮬레이션 생명주기 (Service Pool & Simulation Lifecycle)
Service Pool이 실제 시뮬레이션의 시작과 끝에서 어떻게 동작하는지 보여주는 타임라인입니다.

```text
[Time]     [Simulation Lifecycle]                 [Service Pool Check]
  |
  |        Start Rollout Job
  |               |
  v               v
          +-------------------+
          | 1. ACQUIRE (Wait) | <----------- Is Pool Empty?
          +-------------------+              (Checking...)
                  |
                  | (Got 5 Services)
                  v
          +-------------------+
          | 2. INIT SESSION   | ---> gRPC: Start Session (UUID)
          +-------------------+      (Occupies Slot)
                  |
                  | <======================== LOOP START
                  v
          +-------------------+
          | 3. SIMULATION     | <--- gRPC: Drive / Render / Traffic
          |    (Timesteps)    |      (Using Occupied Slot)
          +-------------------+
                  |
                  | <======================== LOOP END
                  v
          +-------------------+
          | 4. CLOSE SESSION  | ---> gRPC: Close Session
          +-------------------+
                  |
                  |
          +-------------------+
          | 5. RELEASE (Free) | -----------> Returns to Pool
          +-------------------+              (Slot Available)
                  |
                  v
             End Rollout
```

---

## 5. 개발자 & 운영 가이드 (Developer & Ops Guide)

### 5.1. 실행 모드 (Execution Modes)
*   **Inline Mode (`nr_workers=1`)**:
    *   디버깅을 위한 모드입니다. 별도의 프로세스를 띄우지 않고 메인 프로세스 내에서 Worker 로직을 직접 실행합니다.
    *   IDE에서 Breakpoint를 걸고 디버깅하기 좋습니다.
    *   Orphan Detection(부모 프로세스 감시) 기능이 비활성화됩니다.
*   **Subprocess Mode (`nr_workers > 1`)**:
    *   실제 대규모 시뮬레이션을 위한 병렬 처리 모드입니다.
    *   `multiprocessing.Process`로 Worker들을 복제하여 실행합니다.

### 5.2. Skip Mode (Dry Run)
*   `skip=True` 옵션이 켜진 서비스는 실제 gRPC 연결을 맺지 않습니다.
*   대신 Dummy 응답(버전 정보 등)을 반환하며, 주로 **Replay** 작업이나 특정 서비스를 제외하고 테스트할 때 사용됩니다.

### 5.3. 장애 대응 (Fault Tolerance)
*   **Worker Crash**: 개별 Worker 프로세스가 죽으면 `worker/pool.py`에서 이를 감지하지만, 현재 기본 동작은 전체 시뮬레이션 종료로 이어질 수 있습니다.
*   **Job Failure**: 특정 시뮬레이션(Rollout) 하나가 실패하면 `Failed JobResult`가 반환되지만, Worker는 죽지 않고 다음 Job을 계속 처리합니다. (격리성 보장)

### 5.4. 산출물 (Artifacts)
*   **ASL (.asl)**: AlpaSim Log 파일. 시뮬레이션의 모든 상태(위치, 속도 등)가 기록된 바이너리 파일입니다. 나중에 Replay나 시각화에 사용됩니다.
*   **Rclog (.rclog)**: Runtime Camera Log. 렌더링된 카메라 이미지나 메타데이터가 포함될 수 있습니다.

---

## 6. 고급 주제 (Advanced Topics)

프로젝트를 더 깊이 이해하고 수정하려는 개발자를 위한 심화 내용입니다.

### 6.1. 시나리오 구성 (Scenario Configuration)
`config.py`의 `ScenarioConfig` 클래스는 시뮬레이션의 "설계도" 역할을 합니다. 주요 필드는 다음과 같습니다.
*   `n_sim_steps`: 시뮬레이션을 몇 스텝 돌릴지 결정합니다.
*   `control_timestep_us`: 제어 주기 (기본값: 100,000us = 10Hz).
*   `physics_update_mode`: 물리 엔진 업데이트 범위 (`EGO_ONLY` vs `ALL_ACTORS`). 주변 차량까지 물리 적용 시 연산량이 늘어납니다.
*   `cameras`: `RuntimeCameraConfig` 리스트. 해상도(`width`, `height`)와 FPS(`frame_interval_us`)를 여기서 정의합니다.

### 6.2. 텔레메트리 & 성능 지표 (Telemetry & Metrics)
`telemetry/telemetry_context.py`를 통해 Prometheus 형식의 성능 지표를 수집합니다. 병목 현상을 찾을 때 유용합니다.
*   `rpc_duration_seconds`: 각 서비스(Driver, Traffic 등)의 순수 응답 시간 (Latency).
*   `rpc_blocking_seconds`: Worker가 I/O 대기를 하느라 멈춰있던 시간. 이 값이 높다면 비동기 처리가 효율적으로 되고 있다는 뜻일 수도 있고(다른 Job 처리 중), 반대로 서비스가 너무 느리다는 신호일 수도 있습니다.
*   `rpc_queue_depth_at_start`: RPC 호출 시점에 대기 중인 요청 수. 특정 서비스에 부하가 몰리는지 확인할 수 있습니다.

### 6.3. 센서 클럭 모델 (Sensor Clock Model)
`types.py`의 `Clock` 클래스는 센서의 타이밍을 정교하게 모델링합니다.
단순히 "지금 찍어"가 아니라, 실제 카메라처럼 **노출 시간(Shutter Duration)**과 **프레임 간격(Interval)** 개념이 있습니다.
*   `interval_us`: 프레임 간의 시간 간격 (예: 33ms = 30fps).
*   `shutter_duration_us`: 셔터가 열려있는 시간. 모션 블러(Motion Blur) 시뮬레이션 등에 영향을 줍니다.
*   `first_frame_offset_us`: 첫 프레임이 찍히는 시점의 오프셋. 여러 카메라 간의 **동기화 위상(Phase) 차이**를 구현할 때 사용됩니다.

# 1. Overview

애플리케이션은 총 6개의 Job 그룹으로 나뉘어 실행되었으며, 전체적인 흐름은 데이터 로드 및 스키마 추론 → 캐싱 및 카운트 → 집계 연산 → 정렬 및 저장으로 구성된다.

- Job 0, 1: 초기 데이터 로드 및 타입 확인 (Hidden Jobs)
- Job 2: 데이터 필터링, 캐싱(Cache) 및 전체 건수 카운트 (count)
- Job 3: 전체 통계 집계 연산 (reduce)
- Job 4, 5: 정렬을 위한 데이터 샘플링 (sortByKey Pre-computation)
- Job 6: 최종 데이터 변환 및 파일 저장 (saveAsTextFile)

<img width="1689" height="276" alt="Timeline View" src="https://github.com/user-attachments/assets/497cb58e-e016-4282-9671-3df8a549a673" />

# 2. Job 상세 분석

### Job 0, 1: Schema Inference (Metadata Operation)

<div style="display: flex; gap: 10px;"> <img width="242" alt="Stage 1 DAG" src="https://github.com/user-attachments/assets/827da048-2c84-42e9-b3de-ac2d5f1ffefb" /> <img width="220" alt="Stage Detail" src="https://github.com/user-attachments/assets/6dd38020-6b9c-46f0-be1b-76eb51fff0c3" /> </div>

나는 이런 Job이 실행될 거라고 생각하지 못했는데 찾아보니 파일을 읽을 때 자동으로 생성되는 Job이라고 한다. 내가 데이터를 로드 할 때 `inferSchema=True` 옵션을 추가했기 때문에 발생한 Hidden Job이다.

- Stage 1 (Scan & Check): Scan text → DeserializeToObject → mapPartitions
  - Spark는 CSV 파일의 헤더와 일부 데이터를 읽어 각 컬럼의 데이터 타입(String, Timestamp 등)을 스스로 판별한다.
  - 데이터의 이동(Shuffle) 없이 단순 읽기 작업만 수행된다.

관련 코드는 아래와 같다.

```python
def load_raw_rdd(spark: SparkSession, input_path: str) -> RDD:
    # ...
    if input_path.endswith(".csv"):
        # [원인] inferSchema=True 옵션
        # 실제 Action 전, 타입을 확정하기 위해 파일을 미리 스캔함
        df = spark.read.csv(input_path, header=True, inferSchema=True)
    # ...
```

### Job 2: Caching & Counting

<img width="175" alt="Job 2 DAG" src="https://github.com/user-attachments/assets/0837ddbe-017b-4e9a-acac-898bae848082" />

첫 번째 명시적 Action인 count()가 호출되는 단계이다. 여기서 **캐싱(Caching)** 이 수행된다.

- Stage 2 (Pipeline): Scan csv → map (Parsing) → mapPartitions (Filter) → Green Dot
  - Transformation Pipeline: 데이터 로드부터 파싱(parse_row), 필터링(clean_data, transform_data)까지의 과정이 하나의 스테이지로 묶여 처리된다.
  - Cache (Green Dot): 그래프 하단의 초록색 점은 persist 지점을 의미한다. 처리된 데이터는 Executor 메모리에 저장되어 이후 수행되는 Job에서 재사용될 수 있다.

관련 코드는 다음과 같다.

```python
def aggregated_data(valid_trips_rdd: RDD) -> tuple[dict, RDD]:
    # 캐싱 선언 (Lazy Transformation)
    valid_trips_rdd.cache()

    # [Trigger] 첫 번째 Action: count
    # 이 시점에 데이터를 읽고 변환하여 메모리에 올림
    total_trips = valid_trips_rdd.count()
    # ...
```

### Job 3: Global Aggregation (Reduce)

<img width="179" alt="Job 3 DAG" src="https://github.com/user-attachments/assets/3719820f-1906-4c83-baca-c9fa2c45620b" />

전체 매출 및 이동 거리를 계산하기 위한 reduce() 작업이다.

- Stage 3 (Cache Reuse):
  - Cache Hit: Job 2에서 데이터가 이미 메모리에 올라갔기 때문에, Spark는 파일을 다시 읽지 않고(Disk I/O 생략) 메모리에서 데이터를 즉시 가져온다.
  - Reduce: 가져온 데이터에서 필요한 필드만 추출하여 합계를 계산한다. 실행 속도가 매우 빠르다.

관련 코드는 다음과 같다.

```python
    # ...
    if total_trips > 0:
        # [Trigger] 두 번째 Action: reduce
        # 캐시된 데이터를 사용하여 즉시 계산
        total_dist_fare = valid_trips_rdd.map(lambda x: (x[1], x[2])) \
                                         .reduce(lambda a, b: (a[0] + b[0], a[1] + b[1]))
    # ...
```

### Job 4, 5

<div style="display: flex; gap: 10px;"> <img width="359" alt="Job 4 DAG" src="https://github.com/user-attachments/assets/20aefc80-26b7-4791-ba1d-eccedb608de7" /> <img width="359" alt="Job 5 DAG" src="https://github.com/user-attachments/assets/84e15d0f-5be3-4375-a6e3-fd21e1f1bd76" /> </div>

최종 결과 저장을 위한 sortByKey 실행 전, 데이터 분포를 파악하기 위한 사전 작업이다.

> _Sampling: 전역 정렬(Global Sort)을 수행하려면 데이터를 여러 파티션에 균등하게 나눠야 한다. Spark는 이를 위해 Range Partitioner를 생성하며, 이 과정에서 데이터를 샘플링하는 별도의 Job들이 실행된다._

- Stage 7: 각 파티션에서 샘플을 채취하여 드라이버로 전송하는 과정을 보여준다.

관련 코드는 다음과 같다.

```python
def save_result(spark: SparkSession, daily_metrics_rdd: RDD, output_path: str):
    # Transformation: sortByKey
    # 내부적으로 Range Partitioner를 구성하기 위해 Sampling Job을 유발함
    csv_rows_rdd = daily_metrics_rdd.sortByKey().map(...)
    # ...
```

### Job 6

<img width="670" alt="Job 6 DAG" src="https://github.com/user-attachments/assets/860c90fe-5170-49bf-96af-98735fe15346" />

데이터를 변환, 병합하고 최종 파일로 저장하는 마지막 단계이다.

- Stage 8 (Skipped): load → parse → filter
  - Skipped(회색): Job 2에서 생성된 캐시를 100% 재사용했음을 의미한다. 불필요한 재연산을 방지하여 실행 시간을 단축시켰다.
- Stage 9 (Shuffle Prep): reduceByKey
  - 날짜별 집계를 수행하고, 다음 단계인 정렬을 위해 데이터를 섞을(Shuffle Write) 준비를 한다.
- Stage 10 (Result Composition):
  - Shuffle Read & Sort: 날짜별로 모인 데이터를 정렬한다.
  - Union: 헤더 RDD(header_rdd)와 데이터 RDD(csv_rows_rdd)를 결합한다.
  - Coalesce: coalesce(1)을 통해 흩어진 파티션 데이터를 단일 파티션으로 모은다.
  - Save: 최종적으로 파일에 데이터를 쓴다.

관련 코드는 다음과 같다.

```python
    # ...
    # 헤더와 데이터 결합 후 1개 파일로 병합
    final_rdd = header_rdd.union(csv_rows_rdd).coalesce(1)

    # [Trigger] 마지막 Action: saveAsTextFile
    final_rdd.saveAsTextFile(output_path)
```
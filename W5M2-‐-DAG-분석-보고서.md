## 1. DAG 최적화 과정

이 Application의 DAG를 설명하기 전에, 내가 진행했던 최적화 과정을 먼저 설명하고자 한다.
최초 버전은 총 13개의 Job과 17개의 Stage, 작업까지 총 **2.1분**이 소요되었다.

- Job: 13개
- Stage: 17개
- 소요 시간: 2.1분

<img width="1697" height="794" alt="image" src="https://github.com/user-attachments/assets/d342f8a9-c2e5-444c-8cd7-8dbe69178095" />

이제 DAG 최적화를 통해 개선된 부분을 설명하고자 한다.

### 1-1. 불필요한 디버깅용 명령어 제거

최초에 나는 일별 집계 데이터가 잘 생성되었는지 확인하기 위해 `show()` 명령어를 사용했다.
하지만 이 액션은 데이터를 실제로 읽고, Join하고, 집계(Aggregation)하는 모든 연산을 수행한다.
따라서 이 디버깅용 명령은 DAG 최적화를 저하시키므로 제거하였다.

```python
def main():
    # ...
    daily_analysis.show(10) # <- 제거
    # ...
```

수정 이후 아래와 같이 약간의 성능이 개선되었다.

- Job: 13개 -> 10개
- Stage: 17개 -> 13개
- 소요 시간: 2.1분 -> 1.6분

<img width="1690" height="640" alt="image" src="https://github.com/user-attachments/assets/d7a045a3-71ef-4cac-b305-f28e3aa25d59" />

### 1-2. 불필요한 CSV 파일 2회 읽기

기존에 코드는 `inferSchema=True` 옵션을 통해 CSV 파일을 읽어오고 있었다.
하지만 이는 데이터를 읽는 것과 별개로 Schema를 추론하기 위해 데이터를 한 번 더 읽게 된다.

따라서 나는 CSV 파일을 읽음으로써 Schema를 추론하는 대신, Schema를 명시하는 방법으로 수정하였다.

```python
TAXI_SCHEMA = StructType([
    StructField("VendorID", IntegerType(), True),
    StructField("tpep_pickup_datetime", StringType(), True),
    StructField("tpep_dropoff_datetime", StringType(), True),
    # ...
])

WEATHER_SCHEMA = StructType([
    StructField("time", StringType(), True),
    StructField("temperature_2m_C", DoubleType(), True),
    StructField("precipitation_mm", DoubleType(), True),
    # ...
])
```

수정 이후 아래와 같이 약간의 성능이 개선되었다.

- Job: 10개 -> 6개
- Stage: 13개 -> 9개
- 소요 시간: 1.6분 -> 1.1분

<img width="1695" height="436" alt="image" src="https://github.com/user-attachments/assets/b29d498a-c628-4bc1-996a-4215f8e19198" />

## 2. DAG 분석

### Job 0: Data Loading, Filtering & Caching

<img width="241" height="499" alt="image" src="https://github.com/user-attachments/assets/2f67834f-6810-46cf-a649-e64e908176c8" />

Job 0은 코드 마지막의 write 액션이 호출되면서 시작되는 첫 번째 작업이다. Taxi 데이터를 읽고, 정제(Filter)한 뒤, 이후의 Join을 위해 **메모리에 캐싱(Cache)**하는 과정까지를 담당한다.

- Stage 0 (DAG 시각화 분석)
  - Scan csv: load_taxi_data 함수가 실행된다. inferSchema가 없으므로 메타데이터 추론 없이 즉시 TAXI_SCHEMA를 적용해 대용량 CSV 파일을 읽어 들인다.
  - WholeStageCodegen (1): 성능 최적화 구간이다. clean_and_prepare_data 함수 내의 na.drop, filter(trip_distance > 0), filter(year == 2021) 등의 로직이 하나의 효율적인 코드로 통합되어 실행된다.
  - mapPartitionsInternal: 필터링된 데이터에서 필요한 컬럼(pickup_date 등)만 남기고 변환한다.
  - Green Dot (Cache): 그래프 하단의 연두색 점은 taxi_with_date.cache()가 수행되는 지점이다. 정제된 2021년 Taxi 데이터는 이후 Weather 데이터와의 **Join을 위해 Executor 메모리에 저장(Persist)**되며 스테이지가 종료된다.

### Job 1: Weather Data Loading & Broadcast Preparation

<img width="236" height="401" alt="image" src="https://github.com/user-attachments/assets/126b872a-131c-4efe-ad16-b13299a9d6f3" />

Job 1은 Taxi 데이터와 결합(Join)될 Weather 데이터를 처리하는 과정이다. 날씨 데이터는 상대적으로 용량이 작기 때문에, Spark는 이를 효율적으로 처리하기 위해 일반적인 Shuffle 대신 Broadcast 방식을 선택했다.

- Stage 1 (DAG 시각화 분석)
  - Scan csv: load_weather_data 함수가 실행된다. WEATHER_SCHEMA가 명시되어 있으므로 스키마 추론 없이 즉시 날씨 CSV 파일을 읽어 들인다.
  - WholeStageCodegen (1): clean_and_prepare_data 함수 내의 날씨 데이터 변환 로직이 수행된다. 복잡한 컬럼 이름 변경(withColumnRenamed), 날짜 변환(to_date), 그리고 필요한 컬럼만 남기는(select) 작업이 하나의 최적화된 코드로 통합되어 실행된다.
  - BroadcastExchange: 이 스테이지의 핵심이다. Spark Optimizer는 날씨 데이터의 크기가 작다고 판단하여(기본 10MB 이하), Broadcast Hash Join을 계획했다. 따라서 정제된 날씨 데이터를 드라이버가 수집하여, Taxi 데이터가 존재하는 모든 Executor 노드로 복제(Broadcast)하여 전송하는 단계이다.

### Job 2: Main Execution (Join & Aggregation)

<img width="237" height="906" alt="image" src="https://github.com/user-attachments/assets/75336369-4911-4a48-9940-b7d15a8c999d" />

Job 2는 실제 분석 로직의 핵심이 실행되는 단계이다. 메모리에 캐싱된 Taxi 데이터를 읽어와, Broadcast된 Weather 데이터와 결합(Join)하고, 집계(Aggregation)를 위해 데이터를 재분배하는 과정이다.

- Stage 2 (DAG 시각화 분석)
  - Scan csv ~ Green Dot (Cache Lineage): 그래프 상단부는 Job 0에서 수행했던 Taxi 데이터 로드 및 캐싱 과정을 보여주는 **Lineage(족보)**이다. 실제로는 파일 시스템에서 다시 읽는 것이 아니라, 이전에 처리된 결과를 참조한다는 의미이다.
  - InMemoryTableScan: 이 스테이지의 핵심 시작점이다. Spark는 디스크가 아닌 메모리(RAM)에 캐싱된 Taxi 데이터를 즉시 읽어 들인다. I/O 비용이 거의 들지 않아 매우 빠르게 처리된다.
  - WholeStageCodegen (2): 두 가지 주요 연산이 통합되어 수행된다.
  - Broadcast Hash Join: Job 1에서 준비된 Weather 데이터를 참조하여, 각 Executor에서 로컬로 Taxi 데이터와 Join을 수행한다.
  - Partial Aggregation: groupBy 연산의 전단계로, 각 파티션 내에서 미리 부분적인 합계(count, sum 등)를 계산하여 셔플 데이터를 줄인다.
  - Exchange: Shuffle이 발생하는 지점이다. groupBy("pickup_date", ...)를 완료하기 위해, 같은 날짜와 날씨 키를 가진 데이터들을 동일한 Executor로 모으기 위해 데이터를 네트워크를 통해 재분배한다.

### Job 3: Final Aggregation & Coalesce Preparation

<img width="504" height="906" alt="image" src="https://github.com/user-attachments/assets/a53a083b-764f-44d1-b61a-9f7e090473f2" />

Job 3는 앞선 Job 2에서 셔플링(Shuffle)된 데이터를 받아, 최종적인 집계(Final Aggregation)와 정렬(Sort)을 수행하고, 파일을 하나로 합치기 위해 다시 한번 데이터를 이동시키는 단계이다.

- Stage 3 (Skipped)
  - Gray Box (Skipped): 회색으로 표시된 이 영역은 실행되지 않고 **건너뜀(Skipped)**을 의미한다.
    - 이유: 이 스테이지는 **Job 2 (Stage 2)**와 논리적으로 동일한 작업을 나타낸다. Job 2가 이미 데이터를 성공적으로 처리하여 셔플 파일(Shuffle Files)을 디스크에 기록해 두었기 때문에, Spark는 이를 다시 계산하지 않고 기존 결과를 재활용한다.
- Stage 4 (DAG 시각화 분석)
  - AQEShuffleRead: **Adaptive Query Execution(AQE)**가 작동하는 지점이다. Job 2에서 날짜와 날씨별로 그룹화되어 분산 저장된 셔플 데이터를 네트워크를 통해 읽어 들인다. 이때 데이터의 양에 따라 파티션 개수를 동적으로 조절하기도 한다.
  - WholeStageCodegen (3): 최종 연산 로직이 통합되어 수행된다.
  - Final Aggregation: 각 파티션에서 넘어온 부분 합계(Partial Counts/Sums)를 합쳐 최종적인 total_trips, avg_trip_distance, total_revenue를 계산한다.
  - Sort: .orderBy("pickup_date") 로직이 수행되어 날짜순으로 데이터를 정렬한다.
  - Exchange: 코드에 있는 coalesce(1)을 수행하기 위한 준비 단계이다. 정렬이 완료된 데이터를 **단 하나의 파티션(Single Partition)**으로 모으기 위해, 모든 데이터를 특정 Executor로 보내는 셔플(Shuffle)이 발생한다.

### Job 4: Coalesce Preparation (Single Partition Move)

<img width="503" height="903" alt="image" src="https://github.com/user-attachments/assets/1351f70e-b856-4e15-ac69-386d3b16d3a3" />

Job 4는 0.1초라는 매우 짧은 수행 시간에서 알 수 있듯이, 실제 데이터를 디스크에 쓰는 것이 아니라 최종 저장을 위해 데이터를 하나의 파티션으로 모으는 준비 과정이다. 코드에 있는 coalesce(1) 명령어를 수행하기 위해 데이터의 파티셔닝 구조를 변경하는 단계이다.

- Stage 5 (Skipped)
  - Gray Box (Skipped): 이 영역은 이전 Job 3에서 이미 계산된 결과를 재사용하기 때문에 건너뜀(Skipped) 처리되었다.
  - 의미: Job 3에서 수행된 정렬(orderBy) 및 집계 결과가 담긴 셔플 파일들이 이미 디스크에 준비되어 있음을 의미한다.
- Stage 6 (DAG 시각화 분석)
  - AQEShuffleRead: 이전 스테이지(Stage 5/Job 3)의 결과를 읽어 들인다. orderBy를 통해 날짜순으로 정렬된 데이터 블록들이다.
  - WholeStageCodegen (3): 데이터를 이동시키기 전 간단한 포맷팅이나 직렬화(Serialization) 로직이 수행된다.
  - Exchange: 이 스테이지의 핵심 목적이다.
    - 동작: coalesce(1)의 요구사항을 충족하기 위해, 흩어져 있던 데이터 파티션들을 **단 하나의 파티션(Single Partition)**으로 합치기 위한 셔플을 수행한다.
    - 의의: 다음 Job에서 실행될 파일 쓰기 작업(csv)이 단 하나의 파일(part-00000...)만 생성하도록 보장하기 위해, 모든 데이터를 특정 Executor 한 곳으로 몰아주는 과정이다.

### Job 5: Final Data Writing (CSV Output)

<img width="769" height="906" alt="image" src="https://github.com/user-attachments/assets/786c753c-cc75-40b6-86e5-7a3fcbf79574" />

Job 5는 모든 변환과 셔플이 완료된 데이터를 가지고 실제 파일 쓰기(Write) 작업을 수행하여 애플리케이션을 종료하는 단계이다.

- Stage 7 & 8 (Skipped)
  - Gray Boxes (Skipped): 이전 Job들(Job 2, 3, 4)에서 이미 계산되고 셔플링 된 결과(Shuffle Output)가 디스크에 존재하므로, Spark는 이를 다시 계산하지 않고 건너뜀(Skipped) 처리하여 바로 재사용한다.
- Stage 9 (DAG 시각화 분석)
  - AQEShuffleRead: Job 4에서 Exchange를 통해 단 하나의 파티션으로 모아진 데이터를 읽어 들인다. coalesce(1)이 적용되었으므로, 하나의 Executor가 이 작업을 전담하게 된다.
  - WholeStageCodegen (4): 파일로 쓰기 직전, 데이터를 CSV 포맷에 맞게 문자열로 변환(Serialize)하는 로직 등이 통합 수행된다.
  - Coalesce: DAG 상에서 명시적으로 파티션이 하나로 병합됨을 나타낸다. 물리적인 데이터 이동은 이미 이전 Job에서 완료되었고, 여기서는 논리적으로 단일 스트림임을 확정한다.
  - WriteFiles: 이 파이프라인의 최종 목적지이다. 처리된 데이터를 output_path에 .csv 파일로 기록한다. coalesce(1)의 효과로 인해 결과 디렉터리에는 part-00000...csv 단 하나의 파일만 생성된다.
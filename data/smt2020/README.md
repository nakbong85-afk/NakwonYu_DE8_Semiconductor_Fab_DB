# SMT2020 — 이 프로젝트에서 쓰는 가상 팹 모델

- 출처: Kopp, Hassoun, Kalir, Mönch, "SMT2020 — A Semiconductor Manufacturing Testbed", IEEE Transactions on Semiconductor Manufacturing, 2020.
- 받은 곳: GitHub `kwoo-lee/SMAT2022`의 `General Data/dataset 1, 2`(원본 그대로 담은 사본). 원 배포처는 https://p2schedgen.fernuni-hagen.de/index.php/downloads/simulation
- 받은 날: 2026-12-07

| 파일 | 크기 | 모델 |
|---|---|---|
| `SMT_2020_Model_Data_-_HVLM.xlsx` | 129 KB | 대량·소품종 (제품 2종) |
| `SMT_2020_Model_Data_-_LVHM.xlsx` | 18 MB | 소량·다품종 (제품 10종) ← 주로 쓸 것 |

## 무엇이 들어 있나 (규칙이지 기록이 아님)

| 시트 | 내용 |
|---|---|
| `Toolgroups` | 장비 그룹: 구역(AREA), 장비 대수, 배치 장비 여부, 디스패칭 규칙 |
| `Route_Product_N` | 제품 N의 공정 순서: 단계 번호, 공정 이름, 구역, 장비 그룹, 처리 단위(Lot/Wafer/Batch), 처리 시간 분포, 셋업, 재작업 확률, 측정 샘플링 확률, 대기 시간 한도(CQT) |
| `Lotrelease` | 제품별 lot 투입 간격, 우선순위(일반/Hot/SuperHot), lot당 25장, 납기 |
| `Breakdown` | 구역별 고장: 평균 고장 간격, 평균 수리 시간 (지수 분포) |
| `PM` | 정기 정비: 달력 기준 79종, 사용 횟수 기준 213종 |
| `Setups`, `Setup_Matrix_*` | 레시피 바꿀 때 셋업 시간 |
| `Transport` | 장비 사이 이동 시간 (평균 7.5분) |

측정값(두께, CD, 결함 수), lot 이력, 수율은 **들어 있지 않다.** 생성기가 만든다.

## 숫자 (LVHM, 2026-12-07 집계)

| 항목 | 값 |
|---|---|
| 제품 | 10종 (`Product_1` ~ `Product_10`) |
| 제품별 공정 단계 | 242 ~ 583단계, 10개 합계 4,013단계 |
| 측정 단계 | 제품별 65 ~ 137단계 (Def_Met 결함 검사, Litho_Met 노광 계측, TF_Met 막 두께 계측) |
| 장비 | 장비 그룹 106개, 1,313대, 구역 12개 |
| 대기 시간 한도(CQT)가 걸린 단계 | 264개 (예: 세정 후 2시간 안에 다음 공정) |
| 재작업 가능 단계 | 52개 |
| lot 투입 | 제품마다 일반 lot 258.46분마다 1개(하루 약 5.6개 × 10제품), Hot lot 주 1개, SuperHot lot은 Product_3만 |
| 고장 | 구역 11곳, 평균 고장 간격 1주(10,080분) |
| lot 하나의 순수 처리 시간 합 | 약 10 ~ 26일 (대기 없이. Wafer 단위 공정은 25장으로 환산한 대략값) |

구역별 장비 대수: Delay_32 400(대기용 가상 장비), Dry_Etch 312, Litho 170, Wet_Etch 99, TF 79, Diffusion 73, Dielectric 54, Litho_Met 45, Implant 36, Planar 26, Def_Met 15, TF_Met 4.

HVLM은 장비 그룹 106개·1,443대에 제품 2종(`Product_3` 583단계, `Product_4` 343단계)이고, 일반 lot을 51.69분마다 넣는다.

## 이 프로젝트에서의 쓰임

- 생성기가 `Lotrelease`대로 lot을 넣고 `Route_Product_N` 순서대로 장비 그룹에 줄 세워 처리 → 단계마다 시작/끝 이벤트를 Kafka로 보낸다.
- 측정 단계(샘플링 확률만큼)에서 측정값을 만들어 보낸다.
- `Breakdown`/`PM`으로 장비 상태 이벤트를 만든다.
- CQT를 넘긴 lot은 실시간 알림 대상이 된다.

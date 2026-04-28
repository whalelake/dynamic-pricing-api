# 동적 가격 추론 API

BigQuery에서 렌터카 가격 예측 데이터를 조회하는 FastAPI 서버와 Airflow DAG 기반 가격 추론 파이프라인입니다.

## 구성

| 파일 | 설명 |
|------|------|
| `app.py` | FastAPI 서버 — BigQuery 조회 REST API |
| `dynamic_pricing_dag.py` | Airflow DAG — LightGBM 모델 추론 및 GCS 업로드 |

## 기술 스택

- **API 서버**: FastAPI, Pydantic
- **데이터**: Google BigQuery, Google Cloud Storage
- **ML**: LightGBM, scikit-learn, dask
- **파이프라인**: Apache Airflow

## 설치

```bash
pip install fastapi uvicorn google-cloud-bigquery google-cloud-storage \
            lightgbm scikit-learn dask pandas numpy python-dotenv
```

## 환경 변수 설정

```bash
cp .env.example .env
```

```env
GCP_PROJECT_ID=your-gcp-project-id
GCP_CREDENTIALS_PATH=/path/to/your/credentials.json
GCS_BUCKET=your-gcs-bucket-name
```

GCP 인증 설정:

```bash
export GOOGLE_APPLICATION_CREDENTIALS=/path/to/your/credentials.json
```

## FastAPI 서버 실행

```bash
uvicorn app:app --reload --port 8000
```

### 엔드포인트

| 엔드포인트 | 설명 |
|-----------|------|
| `GET /query_bigquery` | BigQuery에서 당일 가격 예측 데이터 조회 |

## Airflow DAG 배포

```bash
cp dynamic_pricing_dag.py $AIRFLOW_HOME/dags/
```

DAG는 BigQuery에서 데이터를 조회하고 LightGBM 모델로 추론 후 결과를 GCS에 업로드합니다.

## 주의사항

- GCP 서비스 계정 JSON 키 파일은 절대 git에 커밋하지 마세요.
- BigQuery 데이터셋과 테이블명은 환경변수 또는 DAG 변수로 관리하세요.

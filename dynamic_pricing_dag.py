# import os
# os.environ['GOOGLE_APPLICATION_CREDENTIALS'] = os.getcwd() +  "/os.environ.get('GCP_CREDENTIALS_FILE', 'credentials.json')"

import warnings
warnings.filterwarnings('ignore')

from airflow import DAG
from airflow.operators.dummy import DummyOperator
from airflow.operators.python import PythonOperator

import pandas as pd
import numpy as np
import dask.dataframe as dd

import pendulum
from datetime import datetime, date, timedelta
import time
from pytz import timezone
from functools import partial

from utils.gcp import (create_if_not_exist_google_storage, 
                       get_gcp_file_count,
                       get_gcp_total_size, upload_to_bucket,
                       validate_bucket_files,
                       get_table_info, validate_table_rows)
from utils.slack import on_failure, on_success
from utils.util import make_directory, make_table_id

from pickle import dump, load
import joblib

from sklearn import preprocessing
from sklearn.preprocessing import MinMaxScaler
#import operator
from lightgbm import LGBMRegressor

from google.cloud import bigquery
from google.cloud import storage


bqclient = bigquery.Client(project=os.environ.get('GCP_PROJECT_ID'))
storage_client = storage.Client(project=os.environ.get('GCP_PROJECT_ID'))

# 데이터 로드 from 빅쿼리
def data_load_from_bigquery():
    query_rentcar= """
    SELECT 
      RBC.reservation_time
      , RBC.company_name
      , RBC.company_code
      , RBC.erp
      , RBC.acceptance_date as accept_date
      , RBC.acceptance_time as accept_time
      , RBC.return_date
      , RBC.return_time
      , RBC.rental_time
      , RBC.rentcar_id
      , RBC.car_name
      , RBC.car_code
      , RM.MADE_YEAR
      , RBC.product_name
      , RBC.product_price
      , RBC.extra_charge as margin
      , RBC.car_maker
      , CASE RBC.car_fuel
          WHEN '가솔린' THEN 'GASOLINE'
          WHEN 'LPG' THEN 'LPG'
          WHEN '경유' THEN 'DIESEL'
          WHEN '전기' THEN 'ELEC'
          WHEN '하이브리드' THEN 'HYBRID'
          ELSE 'None'
        END AS car_fuel
      , RBC.car_type
      , RBC.option_name
      , RBC.client_age
      , RBC.age_group
      , RBC.gender
      , RBC.payment_status
      , RBC.payment_date
      , RBC.payment_time
    FROM
      `{project}.kaflix.RENTCAR_MAKEYEAR` AS RM
    LEFT JOIN `{project}.kaflix.RENTCAR_BASIC_CODE` AS RBC ON RM.COMP_CODE = RBC.company_code AND RM.RENTCAR_ID = RBC.rentcar_id
    """

    query_visitor= """
        SELECT
           DT
           , CORRECTED_PREDICTION
        FROM {project}.forecasting.AIRPORT_PASSENGER_PREDICT_60_TABLE_VIEW_CORRECTED_V1
        """

    query_tw = """
    WITH RENT_CAR AS (
    SELECT
      BEGIN_DATE AS DT,
      COUNT(PARSE_DATE('%Y%m%d', BEGIN_DATE)) AS COUNT_RC
    FROM `{project}.kaflix.ERP_MERGING`
    WHERE 1=1
        AND BEGIN_DATE >= FORMAT_DATE('%Y%m%d', current_date - 120)
        AND BEGIN_DATE <= FORMAT_DATE('%Y%m%d', current_date + 60)
    GROUP BY BEGIN_DATE
    ORDER BY BEGIN_DATE
    ), GROUP_SOLD AS(
    SELECT
       -- SEARCH_DATE
       DT
      , GROUP_SOLD
      , ROUND(AVG(GROUP_SOLD) OVER (ORDER BY UNIXDATE ROWS BETWEEN 6 PRECEDING AND CURRENT ROW),0) AS MA7_GROUP_SOLD
      FROM (
        SELECT 
        --SEARCH_DATE
         UNIX_DATE(PARSE_DATE('%Y-%m-%d', DEPART_DATE)) AS UNIXDATE
        ,CONCAT(CAST(FORMAT_DATE("%E4Y", CAST(LEFT(DEPART_DATE,10) as date)) AS string),
                   CAST(FORMAT_DATE("%m", CAST(LEFT(DEPART_DATE,10) as date)) AS string),
                   CAST(FORMAT_DATE("%d", CAST(LEFT(DEPART_DATE,10) as date)) AS string)) AS DT
        , SUM(GROUP_SOLD) AS GROUP_SOLD
      FROM
        `{project}.kaflix.TWAY_KAFLIX`
      WHERE SEARCH_DATE = FORMAT_DATE('%Y-%m-%d', current_date - 1) 
            AND DEPART_DATE >= FORMAT_DATE('%Y-%m-%d', current_date + 5 ) 
      GROUP BY SEARCH_DATE, DEPART_DATE 
      ORDER BY SEARCH_DATE, DEPART_DATE)
    UNION ALL
    SELECT 
      FORMAT_DATE('%Y%m%d',DEPART_DATE) AS DT
      , GROUP_SOLD 
      , MA7_GROUP_SOLD
      FROM 
      `{project}.kaflix.TWAY_GROUP_SOLD`
    ORDER BY DT 
    ),VISITORS AS (
        SELECT
            DT AS DT
            ,SUM(PCOUNT) AS VISITORS
        FROM (
            SELECT
            CONCAT(SUBSTR(CAST(DT AS string),0,4), SUBSTR(CAST(DT AS string),6,2), SUBSTR(CAST(DT AS string), 9,2)) AS DT,
            ARRIVE_PPL AS PCOUNT
            FROM
            `{project}.kaflix.AIRLINE_PASSENGER`) 
        WHERE DT >=FORMAT_DATE('%Y%m%d', current_date - 120)
        GROUP BY DT
        ORDER BY DT DESC
    )
    SELECT 
      A.DT,
      A.COUNT_RC,
      B.GROUP_SOLD,
      C.VISITORS,
      ROUND(AVG(A.COUNT_RC) OVER(ORDER BY UNIX_DATE(PARSE_DATE('%Y%m%d', A.DT)) RANGE BETWEEN 6 PRECEDING AND CURRENT ROW), 3) AS SMA7_COUNT_RC,
      MA7_GROUP_SOLD AS SMA7_GROUP_SOLD,
      --ROUND(AVG(B.TOTAL_SOLD) OVER(ORDER BY UNIX_DATE(PARSE_DATE('%Y%m%d', A.DT)) RANGE BETWEEN 6 PRECEDING AND CURRENT ROW), 3) AS SMA7_TOTAL_SOLD,
      ROUND(AVG(C.VISITORS) OVER(ORDER BY UNIX_DATE(PARSE_DATE('%Y%m%d', C.DT)) RANGE BETWEEN 6 PRECEDING AND CURRENT ROW), 3) AS SMA_VISITORS
    FROM RENT_CAR A
    LEFT JOIN GROUP_SOLD B ON A.DT=B.DT
    LEFT JOIN VISITORS C ON A.DT=C.DT
    ORDER BY DT
        """

    query_rp = """
    SELECT
      DISTINCT(DATE_TRUNC(START_DATE, DAY)) AS START_DATE
      , LT
      , APPROX_QUANTILES(ROUND(PRICE/48,-2), 4)[OFFSET(0)] as DAILY_MIN
      --, APPROX_QUANTILES(ROUND(PRICE/48,-2), 4)[OFFSET(1)] as DAILY_Q1
      , APPROX_QUANTILES(ROUND(PRICE/48,-2), 4)[OFFSET(2)] as DAILY_Q2
      --, APPROX_QUANTILES(ROUND(PRICE/48,-2), 4)[OFFSET(3)] as DAILY_Q3
      --, APPROX_QUANTILES(ROUND(PRICE/48,-2), 4)[OFFSET(4)] as DAILY_MAX
      --, ROUND(AVG(PRICE/48),0) AS DAILY_MEAN
    FROM (
      SELECT
        PARSE_DATE('%Y-%m-%d', substr(SEARCH_DATE, 1, 10)) as SEARCH_DATE
        , PARSE_DATE('%Y-%m-%d',substr(START_DATE, 1, 10)) as START_DATE
        , EXTRACT (DAY FROM PARSE_DATE('%Y-%m-%d',substr(START_DATE, 1, 10)) -PARSE_DATE('%Y-%m-%d',substr(SEARCH_DATE, 1, 10))) AS LT
        , MODEL_NAME
        , PRICE
      FROM {project}.kaflix.RENTALCAR_PLATFORM
      WHERE EXTRACT (DAY FROM PARSE_DATE('%Y-%m-%d',substr(START_DATE, 1, 10)) -PARSE_DATE('%Y-%m-%d',substr(SEARCH_DATE, 1, 10))) > 7
            AND EXTRACT (DAY FROM PARSE_DATE('%Y-%m-%d',substr(START_DATE, 1, 10)) -PARSE_DATE('%Y-%m-%d',substr(SEARCH_DATE, 1, 10))) <22
            AND MODEL_NAME LIKE '%K5%')
    GROUP BY SEARCH_DATE, START_DATE, LT
    ORDER BY START_DATE
        """
    query_rp_compare = """
    SELECT 
      *
    FROM `{project}.kaflix.RENTALCAR_PLATFORM_YEAR` 
    where PLATFORM = 'JEJUPASS'
    order by SEARCH_DATE desc
    """

    # 데이터 로드 from 빅쿼리
    jjps_o= bqclient.query(query_rentcar).to_dataframe()
    visitor_o= bqclient.query(query_visitor).to_dataframe()
    tw_o=bqclient.query(query_tw).to_dataframe()
    rp_o=bqclient.query(query_rp).to_dataframe()
    rp_compare_o=bqclient.query(query_rp_compare).to_dataframe()

    jjps=jjps_o.copy()
    visitor=visitor_o.copy()
    tw=tw_o.copy()
    rp=rp_o.copy()
    rp_c=rp_compare_o.copy()
    
    return jjps, visitor, tw, rp, rp_c 

jjps, visitor, tw, rp, rp_c=data_load_from_bigquery()

# 차량 모델 찾기
def find_car(rp_c_df, cha_name):
    df=rp_c_df.copy()
    df_cn=df['MODEL_NAME'].to_frame().reset_index().drop(labels='index', axis=1)
    key_list=[]
    for i in tqdm(range(len(df_cn))):
        if cha_name in df_cn['MODEL_NAME'][i]:
            key_list.append(i)
    return df.iloc[key_list]

## 경쟁 플랫폼사의 최저가/평균가/LT

# 오늘 기준 LT 2주/3주 날짜 데이터프레임 생성, start_lt=1은 오늘 기준, start_lt=0은 어제 기준, 오늘 기준은 오후 1시 이후 조회 가능
def create_date_lt(start_lt):
    search_date_array = []
    accept_date_array = []
    local_tz=pendulum.timezone("Asia/Seoul")
    i=7
    for accept_date in range(start_lt+7,start_lt+21):
        i=i+1
        a_start_date = datetime.now(tz=local_tz) + timedelta(accept_date)
        a_result_date = a_start_date.strftime('%Y-%m-%d')
        accept_date_array.append(a_result_date)
        s_start_date = a_start_date - timedelta(i)
        s_result_date = s_start_date.strftime('%Y-%m-%d')
        search_date_array.append(s_result_date)
    dict = {'search_date' : search_date_array, 'accept_date':accept_date_array}
    df=pd.DataFrame(dict)
    df['search_date']=df['search_date'].astype('datetime64[ns]')
    df['accept_date']=df['accept_date'].astype('datetime64[ns]')
    df['search_date']=df['search_date'].astype('str')
    df['accept_date']=df['accept_date'].astype('str')
    return df

## 경쟁사 평균가/최저가, start_lt=1은 오늘 기준, start_lt=0은 어제 기준, 오늘 기준은 오후 1시 이후 조회 가능
def competitor_price_mean_min_lt(rp_df, start_lt):
    rp=rp_df.copy()
    temp = rp['LT'].apply(np.ceil).apply(lambda x: pd.Timedelta(x, unit='D'))
    rp['SEARCH_DATE']=rp['START_DATE']-temp
    rp=rp[['SEARCH_DATE','START_DATE','LT','DAILY_MIN','DAILY_Q2']]
    rp.columns=['search_date','accept_date','lead_time','co_min','co_q2']
    rp['search_date']=rp['search_date'].astype('datetime64[ns]')
    rp['accept_date']=rp['accept_date'].astype('datetime64[ns]')
    temp_df=create_date_lt(start_lt)
    temp_df['search_date']=temp_df['search_date'].astype('datetime64[ns]')
    temp_df['accept_date']=temp_df['accept_date'].astype('datetime64[ns]')
    rp_=pd.merge(temp_df,rp)
    rp_=rp_.fillna(method='ffill')
    rp_=rp_.fillna(method='bfill')
    def lt_category(x):
        if 7<x<=14:
            return "0"
        elif 14<x<=21:
            return "1"
        else :
            return "3"
    rp_['lead_time']=rp_['lead_time'].apply(lambda x:lt_category(x))
    rp_['lead_time']=rp_['lead_time'].astype('int64')
    rp_['accept_date']=rp_['accept_date'].astype('datetime64[ns]')
    return rp_

print(competitor_price_mean_min_lt(rp,1))

# 입도객수 예상값
def predict_visitor(visitor_df):
    df=visitor_df.copy()
    df['DT']=pd.to_datetime(df['DT']).dt.strftime('%Y-%m-%d')
    df.columns=['accept_date','visitor']
    # 입도객에 따른 수요 등급 1~6
    def visitor_category(x):
        if x > 45000:
            return "6"
        elif 43000 < x <= 45000:
            return "5"
        elif 41000 < x <= 43000:
            return "4"
        elif 39000 < x <= 41000:
            return "3"
        elif 36000 < x <= 39000:
            return "2"
        else:
            return "1"
    df['visitor_category']=df["visitor"].apply(lambda x:visitor_category(x))
    df_=df[['accept_date','visitor_category']]
    df_['accept_date']=df_['accept_date'].astype('datetime64[ns]')
    return df_

# 항공 단체 판매석
def tw_group(tw_df):
    df=tw_df.copy()
    df=df[['DT','GROUP_SOLD']].rename(columns={'DT':'accept_date','GROUP_SOLD':'group_sold'})
    def group_category(x):
        if x > 390:
            return "4"
        elif 260 < x <= 390:
            return "3"
        elif 130 < x <= 260:
            return "2"
        else :
            return "1"
    df['group_category']=df["group_sold"].apply(lambda x:group_category(x))
    df_=df[['accept_date','group_category']]
    df_['accept_date']=df_['accept_date'].astype('datetime64[ns]')
    return df_

# ## 선택된 자동차 모델의 전체 평균가 대비 각 연식/연료별 평균 가격 비율
def find_car_model_price(jjps_df,cha_name):
    # 렌트카 & 입도객 데이터 처리
    # 날짜 순으로 정렬
    df=jjps_df.copy()
    df=df.sort_values(by='accept_date')

    # 렌탈 일수 
    df['rental_day']=(df['rental_time']/24).round(1)

    # 날짜 데이터 변환
    df['accept_date']=df['accept_date'].astype('datetime64[ns]')
    df['payment_date']=(df['payment_date'].dt.date).astype('str').astype('datetime64[ns]')
    
    # 인수일 기준 2022년 데이터만
    df['accept_year']=pd.DatetimeIndex(df['accept_date']).year
    df=df[df['accept_year']>=2022]
    
    # 지불일 기준 년,월,일,시간
    
    # 렌털기간 7일 이하만 선택
    df=df[df['rental_day']<=7]

    # 리드타임 계산
    df['lead_time']=(df['accept_date']-df['payment_date']).dt.days

    # 리드타임 8~21일 이하만 선택
    df=df[df['lead_time']<=21]
    df=df[df['lead_time']>=8]

    # 취소되지 않은 것만 선택
    df=df[df['payment_status']=='APPROVAL']

    # 고객 판매가(초특가 기준) 컬럼 : 입금가 + 할증 수수료
    df['customer_price']=df['product_price']+df['margin']

    # 시간당 고객 판매가 : 고객 판매가 / 렌탈 시간
    df['cp_hour_price']=(df['customer_price']/df['rental_time']).round(-2)
    
    # 중복 제거
    df=df.drop_duplicates(['reservation_time','accept_date','accept_time','return_date','rentcar_id'])

    df_cn=df['car_name'].to_frame().reset_index().drop(labels='index', axis=1)
    key_list=[]
    for i in tqdm(range(len(df_cn))):
        if cha_name in df_cn['car_name'][i]:
            key_list.append(i)
    cm=df.iloc[key_list]
    cm_yf=cm[['MADE_YEAR','car_fuel','cp_hour_price']]
    cm_yf['yf']=cm['MADE_YEAR'].str[:7] + cm['car_fuel']
    cm_yf_price=cm_yf.groupby(['yf'])['cp_hour_price'].mean().round(0).to_frame().reset_index().rename(columns={'yf':'year/fuel','cp_hour_price':'mean'})
    cm_yf_price['ratio']=round(cm_yf_price['mean']/round(cm_yf['cp_hour_price'].mean(),0),2)
    
    return cm_yf_price    

## 자동차 모델 찾기
def find_car_model(jjps_df,cha_name):
    df=jjps_df.copy()
    # 날짜 순으로 정렬
    df=df.sort_values(by='accept_date')

    # 렌탈 일수 
    df['rental_day']=(df['rental_time']/24).round(1)

    # 날짜 데이터 변환
    df['accept_date']=df['accept_date'].astype('datetime64[ns]')
    df['payment_date']=(df['payment_date'].dt.date).astype('str').astype('datetime64[ns]')

    # 렌털기간 7일 이하만 선택
    df=df[df['rental_day']<=7]

    # 리드타임 계산
    df['lead_time']=(df['accept_date']-df['payment_date']).dt.days

    # 리드타임 60일 이하만 선택
    df=df[df['lead_time']<=60]
    df=df[df['lead_time']>=0]

    # 취소되지 않은 것만 선택
    df=df[df['payment_status']=='APPROVAL']

    #분기 컬럼 추가
    df['quarter']=df['accept_date'].dt.quarter

    # 연도 컬럼 추가
    df['accept_year']=pd.DatetimeIndex(df['accept_date']).year
    
    # 월 컬럼 추가
    df['accept_month']=pd.DatetimeIndex(df['accept_date']).month

    # 인수시간 int형을 변환
    df['accept_time']=df['accept_time'].astype('int64')
    df['payment_time']=df['payment_time'].astype('int64')

    # 고객 판매가(초특가 기준) 컬럼 : 입금가 + 할증 수수료
    df['customer_price']=df['product_price']+jjps['margin']

    # 시간당 고객 판매가 : 고객 판매가 / 렌탈 시간
    df['cp_hour_price']=(df['customer_price']/df['rental_time']).round(-2)
    
    # 연료/연식 추가
    df['yf']=df['MADE_YEAR'].str[:7]+df['car_fuel']
    
    # 2022년 이후 데이터만 
    df22=df[df['accept_year']>=2022]
    df22_cn=df22['car_name'].to_frame().reset_index().drop(labels='index', axis=1)
    key_list=[]
    for i in tqdm(range(len(df22_cn))):
        if cha_name in df22_cn['car_name'][i]:
            key_list.append(i)
    cm=df22.iloc[key_list]
    return cm

## 가격 시뮬레이션을 위한 데이터셋
## 경쟁사 최저가/중위가, start_lt=1은 오늘 기준, start_lt=0은 어제 기준, 오늘 기준은 오후 1시 이후 조회 가능
def simulation_raw(start_lt, index=0):
    raw=pd.merge(competitor_price_mean_min_lt(rp, start_lt), predict_visitor(visitor),how='left', on='accept_date') 
    raw_f=pd.merge(raw, tw_group(tw), how='left', on='accept_date')

    cp_hour_price=[*range(100, 10100, 100)]
    simulation=pd.DataFrame(cp_hour_price, columns=['cp_hour_price'])
    simulation = pd.merge(simulation, (pd.concat([raw_f.loc[[index]]]*100, ignore_index=True)), left_index=True, right_index=True)
    simulation['visitor_category']=simulation['visitor_category'].astype('int64')
    simulation['group_category']=simulation['visitor_category'].astype('int64')
    return simulation, raw_f

a,b=simulation_raw(1)
print(a)
print(b)

## 해당 차종 전체 평균 예측 가격 리스트 생성
def pp_list(start_lt,rent_hour):
    sim_, raw=simulation_raw(start_lt)
    predicted_price=[]
    for j in range(len(raw['accept_date'])):

        # start_lt는 0(어제)또는 1(오늘)로 고정, index는 0~13까지 
        sim_, raw=simulation_raw(start_lt,j)

        # load model
        LGB = joblib.load('lgb_min_q2.pkl')

        scaler_Y_tr = load(open('./scaler_Y_tr_min_q2.pkl', 'rb'))
        scaler_X_tr = load(open('./scaler_X_tr_min_q2.pkl', 'rb'))

        continous_feature=['co_min','co_q2','cp_hour_price','group_category','visitor_category']
        category_feature=['lead_time']
        #remove_feature=['search_date','accept_date']

        sim_con=scaler_X_tr.transform(sim_[continous_feature])
        sim_cat = sim_[category_feature].to_numpy()
        sim_scaled = np.concatenate((sim_con, sim_cat), axis=1)

        sim_preds=LGB.predict(sim_scaled)
        sim_preds=pd.DataFrame(scaler_Y_tr.inverse_transform(sim_preds.reshape(-1,1)).round(2)).rename(columns={0:'predict'})

        sim_result=pd.concat([sim_,sim_preds], axis=1)

        # fig = px.scatter(sim_result, x="cp hour price", y="predict")
        # fig.show()

        daily_price=sim_result[sim_result['predict']==sim_result['predict'].max()]['cp_hour_price'].max()*rent_hour
        predicted_price.append(daily_price)
    return predicted_price

## 연식/연료별 예측 가격 데이터 프레임 생성
def pp_yf(start_lt,rent_hour,cha_name):
    pp=pp_list(start_lt,rent_hour)
    cm=find_car_model_price(jjps,cha_name)
    dict={'predicted_price':(pp)}
    pp_df=pd.DataFrame(dict).transpose()
    accept_date=competitor_price_mean_min_lt(rp,start_lt).accept_date.astype('str').tolist()
    #accept_date=('_'+competitor_price_mean_min_lt(rp,-1).accept_date.astype('str').str.replace('-','_')).tolist()
    pp_df.columns=accept_date
    #pp_df

    temp_df=pd.DataFrame()
    for i in range(len(cm)):
        temp=pd.concat([pp_df,round(pp_df*cm.iloc[i,2],-2)]).iloc[-1,:].to_frame().transpose()
        i=i+1
        temp_df=temp_df.append(temp)
    
    #temp_df['yf']=cm['year/fuel'].tolist()
    temp_df=temp_df.set_axis(cm['year/fuel'].tolist(), axis='index')
    return temp_df

pp_yf(1,24,'K5')

## GCP 업로드를 하기전 BI 시각화를 위한 데이터 처리_1
def data_set_for_post_process(start_lt,rent_hour,char_name):
    simulation_set,raw=simulation_raw(start_lt)
    to_upload=pp_yf(start_lt,rent_hour, char_name).transpose()
    to_upload=to_upload.reset_index().rename(columns={'index':'accept_date'})
    to_upload['accept_date']=to_upload['accept_date'].astype('datetime64[ns]')
    to_upload_f=pd.merge(raw, to_upload)
    return to_upload_f

## 마진 up & down 데이터 처리 
def price_up_down(margin_ratio, up_ratio, down_ratio):
    data_set=data_set_for_post_process(1,24,'K5')
    up_down = pd.DataFrame()
    for i in range(len(data_set)):
        each_row=data_set.iloc[i,:].to_frame().transpose()
        each_row_70=round((each_row.iloc[:,7:]-(each_row.iloc[:,7:]*margin_ratio)*down_ratio).astype('float32'),-2)
        each_row_100=round((each_row.iloc[:,7:]-(each_row.iloc[:,7:]*margin_ratio)*0).astype('float32'),-2)
        each_row_130=round((each_row.iloc[:,7:]+(each_row.iloc[:,7:]*margin_ratio)*up_ratio).astype('float32'),-2)
        each_row_concat=pd.concat([each_row_70,each_row_100,each_row_130])
        ratio_column = pd.DataFrame({'ratio':['down30','nomal','up30']})
        each_row_concat_date=pd.concat([each_row.iloc[:,:7],ratio_column.set_index(each_row_concat.index),each_row_concat], axis=1)
        up_down=pd.concat([up_down, each_row_concat_date])
    return up_down

price_up_down(0.3,0.3,0.3)

## GCP 업로드를 하기전 BI 시각화를 위한 데이터 처리_2_yf를 컬럼으로
def data_process_1_to_upload(margin_ratio=0.3,up_ratio=0.3,down_ratio=0.3):
    price_up_down_df=price_up_down(margin_ratio,up_ratio,down_ratio)
    result_df=pd.DataFrame()
    for i in range(8,28,1):
        temp_1=pd.DataFrame(price_up_down_df.iloc[:,i:i+1].columns.tolist()*len(price_up_down_df),columns=['yf'])
        temp_2=price_up_down_df.iloc[:,i:i+1].reset_index()
        result=pd.concat([temp_1, temp_2], axis=1).drop(['index'], axis=1)
        result_df=pd.concat([result_df,result], axis=1)
    return result_df

data_process_1_to_upload(0.3,0.3,0.3)

# GCP에 업로드하기 위한 최종 예측가격 데이터 
def data_process_final_to_upload(margin_ratio=0.3,up_ratio=0.3,down_ratio=0.3):
    price_up_down_df_=price_up_down(margin_ratio,up_ratio,down_ratio)
    processed_1_df=data_process_1_to_upload(margin_ratio,up_ratio,down_ratio)
    temp_df=pd.DataFrame()
    for i in range(2,41,2):
        result_1=pd.concat([price_up_down_df_.iloc[:,:8].reset_index(),processed_1_df.iloc[:,i-2:i]],axis=1).drop(labels='index', axis=1)
        result_1.columns=['search_date', 'accept_date', 'lead_time', 'co_min', 'co_q2', 'visitor_category',
                          'group_category','ratio','yf', 'price']
        temp_df=pd.concat([temp_df,result_1])
    return temp_df

data_process_final_to_upload()

#제주패스에서 표출된 가격 데이터 처리
def actual_exposed_price(char_name):
    cm=find_car(rp_c,char_name)
    cm_=cm[['SEARCH_DATE','START_DATE','MODEL_NAME','MODEL_FUEL','MODEL_WHOLE_YEAR','PRICE']]
    cm_['MODEL_YEAR'] = '20' + cm_['MODEL_WHOLE_YEAR']
    cm_=cm_[['SEARCH_DATE','START_DATE','MODEL_NAME','MODEL_FUEL','MODEL_YEAR','PRICE']]
    def model_fuel(x):
        if x == "1":
            return "GASOLINE"
        elif x == "2":
            return "DIESEL"
        elif x == "3":
            return "LPG"
        elif x == "4":
            return "HYBRID"
        elif x == "5":
            return "ELEC"
        else:
            return "0"
    cm_['MODEL_FUEL']=cm_['MODEL_FUEL'].apply(lambda x:model_fuel(x))
    cm_['yf']=cm_['MODEL_YEAR']+cm_['MODEL_FUEL']
    cm_.columns=['search_date','accept_date','model_name','model_fuel','model_year','price','yf']
    cm_=cm_[['search_date','accept_date','model_name','yf','price']]
    cm_['price']=cm_['price']/2
    result=cm_.sort_values(['accept_date','price'])
    return result

actual_exposed_price('K5').head()

## 데이터 Upload to GCP 스토리지
def upload_to_bucket(predicted_price, exposed_price):
    df_pp=predicted_price
    df_ep=exposed_price
    df_pp.to_csv('K5_predicted_price_mq.csv', encoding='cp949')
    df_ep.to_csv('K5_exposed_price_mq.csv', encoding='cp949')
    
    end_time = datetime.now(timezone('Asia/Seoul'))
    e_time_re = end_time.strftime('%Y%m%d_%H%M%S_%f')[:-3]
    filename_pp = "K5_predicted_price_mq_" + e_time_re + ".csv"
    filename_ep = "K5_exposed_price_mq_" + e_time_re + ".csv"



    bucket = storage_client.get_bucket(os.environ.get("GCS_BUCKET"))

    path_file_pp=f'ml_result/dp_ver1/{filename_pp}'
    path_file_ep=f'ml_result/dp_ver1/{filename_ep}'

    blob_pp = bucket.blob(path_file_pp)
    blob_pp.upload_from_filename('K5_predicted_price_mq.csv')
    blob_ep = bucket.blob(path_file_ep)
    blob_ep.upload_from_filename('K5_exposed_price_mq.csv')

#upload_to_bucket(data_process_final_to_upload(),actual_exposed_price('K5'))

## 데이터 Upload to GCP 빅쿼리 from GCP 스토리지
def upload_to_bigquery_from_bucket():
    filenames = [
        f"ml_result/dp_ver1/*_predicted_price_mq_*.csv",
        f"ml_result/dp_ver1/*_exposed_price_mq_*.csv"
    ]
    
    df_pp=dd.read_csv(f"gs://{os.environ.get('GCS_BUCKET')}/{filenames[0]}", encoding='cp949').compute()
    df_pp.drop(df_pp.columns[0], axis=1, inplace=True)
    print(df_pp)
    
    print("DF Shape:", df_pp.shape)
    print("DF Dtypes:", df_pp.dtypes)
    
    df_ep=dd.read_csv(f"gs://{os.environ.get('GCS_BUCKET')}/{filenames[1]}", encoding='cp949').compute()
    df_ep.drop(df_ep.columns[0], axis=1, inplace=True)
    print(df_ep)    

    print("DF Shape:", df_ep.shape)
    print("DF Dtypes:", df_ep.dtypes)
    
    table_id_pp = "{project}.forecasting_stg.DP_predicted_price_mq_v1"
    table_id_ep = "{project}.forecasting_stg.DP_exposed_price_mq_v1"
    
    job_config = bigquery.job.LoadJobConfig()
    job_config.write_disposition = bigquery.WriteDisposition.WRITE_TRUNCATE
    
    bqclient.load_table_from_dataframe(df_pp, table_id_pp, job_config=job_config)
    bqclient.load_table_from_dataframe(df_ep, table_id_ep, job_config=job_config)

#upload_to_bigquery_from_bucket()

##### MAIN #####
    
admin = ["kay"]
local_tz = pendulum.timezone("Asia/Seoul")
apply_env = "stg"  # prd

gcp_root_directory = "ml_result/dp_ver1"

destination_table_name_DP_exposed_price_mmq_v1 = "DP_exposed_price_mmq_v1"
destination_table_name_DP_exposed_price_mq_v1 = "DP_exposed_price_mq_v1"
destination_table_name_DP_predicted_price_mmq_v1 = "DP_predicted_price_mmq_v1"
destination_table_name_DP_predicted_price_mq_v1 = "DP_predicted_price_mq_v1"

dataset = os.environ[f"gcp_bq_ds_forecasting_{apply_env}"]


dag = DAG(
    dag_id=f"dynamic_pricing_inference_to_google_storage_v1_test_{apply_env}",
    description=f"{apply_env}_dynamic_pricing 예측결과를 GoogleStorage에 업로드한다.",
    start_date = datetime(2023, 1, 11, tzinfo=local_tz),
    schedule_interval = '10, 13, 16 * * *',
    tags=["dynamic_pricing", "storage", apply_env] + admin,
)


dp_upload_to_storage_task = PythonOperator(
    task_id = "dynamic_pricing_upload_to_storage",
    python_callable = upload_to_bucket(data_process_final_to_upload(),actual_exposed_price('K5')),
    dag = dag,
    on_failure_callback = partial(on_failure, admin = admin)
)

check_before_bigquery_table_info_ep_mmq_v1_task = PythonOperator(
    task_id="check_before_bigquery_table_info_ep_mmq_v1",
    python_callable=get_table_info,
    op_kwargs = {"table_id": make_table_id(dataset, destination_table_name_DP_exposed_price_mmq_v1)},
    provide_context=True,
    dag=dag,
    on_failure_callback=partial(on_failure, admin=admin)
)

check_before_bigquery_table_info_ep_mq_v1_task = PythonOperator(
    task_id="check_before_bigquery_table_info_ep_mq_v1",
    python_callable=get_table_info,
    op_kwargs = {"table_id": make_table_id(dataset, destination_table_name_DP_exposed_price_mq_v1)},
    provide_context=True,
    dag=dag,
    on_failure_callback=partial(on_failure, admin=admin)
)

check_before_bigquery_table_info_pp_mmq_v1_task = PythonOperator(
    task_id="check_before_bigquery_table_info_pp_mmq_v1",
    python_callable=get_table_info,
    op_kwargs = {"table_id": make_table_id(dataset, destination_table_name_DP_predicted_price_mmq_v1)},
    provide_context=True,
    dag=dag,
    on_failure_callback=partial(on_failure, admin=admin)
)

check_before_bigquery_table_info_pp_mq_v1_task = PythonOperator(
    task_id="check_before_bigquery_table_info_pp_mq_v1",
    python_callable=get_table_info,
    op_kwargs = {"table_id": make_table_id(dataset, destination_table_name_DP_predicted_price_mq_v1)},
    provide_context=True,
    dag=dag,
    on_failure_callback=partial(on_failure, admin=admin)
)

dp_upload_to_bigquery_from_storage = PythonOperator(
    task_id="dynamic_upload_to_bigquery_from_storage",
    python_callable=upload_to_bigquery_from_bucket(),
    dag=dag,
    on_failure_callback=partial(on_failure, admin=admin)
)


validate_task = PythonOperator(
    task_id="validate_table_rows",
    python_callable=validate_table_rows,
    op_kwargs={
        "before_task_id": "check_before_bigquery_table_info", 
        "after_task_id": "check_after_bigquery_table_info",
        "validate_type": "add",
    },
    provide_context=True,
    dag=dag,
    on_failure_callback=partial(on_failure, admin=admin)
)

slack_alert_task = DummyOperator(
    task_id="send_to_slack_with_validates",
    on_success_callback=partial(on_success, task_id="validate_table_rows"),
    dag=dag,
)


(
    dp_upload_to_storage_task
    >> check_before_bigquery_table_info_ep_mmq_v1_task
    >> check_before_bigquery_table_info_ep_mq_v1_task
    >> check_before_bigquery_table_info_pp_mmq_v1_task
    >> check_before_bigquery_table_info_pp_mq_v1_task
    >> dp_upload_to_bigquery_from_storage
    >> validate_task
    >> slack_alert_task
)
import os
os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = os.environ.get("GCP_CREDENTIALS_PATH", "")

import json

from fastapi import FastAPI, HTTPException
from google.cloud import bigquery
from pydantic import BaseModel
from typing import List, Dict

from google.cloud import bigquery

app = FastAPI()
bigquery_client = bigquery.Client()

# class QueryResult(BaseModel):
#     data: List[Dict]

@app.get("/query_bigquery", response_model=Dict[str, List[Dict]])
async def query_bigquery() -> Dict[str, List[Dict]]:
    query = """
        SELECT
          search_date
          , search_time_x
          , start_date
          , end_date
          , entrpsNm
          , clientId as comp_code
          , vhcleNm
          , vhcleNmOrigin as car_code
          , discountPrice
          , flexibleAmount
          , yf
          , prepaid_partner
          , TRUNC(revised_flexibleAmount,0) AS revised_flexibleAmount
        FROM
          `' + os.environ.get("GCP_PROJECT_ID", "YOUR_PROJECT_ID") + '.forecasting.DP_5P_mmq_v3`
        where over25_30=1 
              and search_date=CAST(EXTRACT(DATE FROM CURRENT_DATETIME("Asia/Seoul")) AS STRING)
              -- and search_time_x=CAST((EXTRACT(HOUR FROM CURRENT_DATETIME("Asia/Seoul"))-1) AS STRING)
              and search_time_x='12'
        order by start_date
    """
    
    try:
        # Print the received query
        print(f"Executing query: {query}")

        # Execute the query
        query_job = bigquery_client.query(query)
        results = query_job.result()
        
        # Convert results to a list of dictionaries
        data = [dict(row.items()) for row in results]

        # Return the result as a dictionary with a "data" key
        return {"data": data}
    
    except Exception as e:
        print(f"Exception details: {e}")
        raise HTTPException(status_code=500, detail=str(e))